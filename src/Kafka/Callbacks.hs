{-# LANGUAGE OverloadedStrings #-}
module Kafka.Callbacks
( errorCallback
, logCallback
, statsCallback
, oauthbearerTokenRefreshCallback
, oauthbearerTokenRefreshCallback'
, Callback
)
where

import Control.Concurrent (rtsSupportsBoundThreads)
import Control.Exception (SomeException, displayException, try)
import Control.Monad (when)
import Data.ByteString (ByteString)
import Data.Text (Text)
import qualified Data.Text as Text
import Kafka.Internal.RdKafka (rdKafkaConfSetErrorCb, rdKafkaConfSetLogCb, rdKafkaConfSetStatsCb, rdKafkaConfEnableSaslQueue, rdKafkaConfSetOAuthBearerTokenRefreshCb, rdKafkaOAuthBearerSetToken, rdKafkaOAuthBearerSetTokenFailure)
import Kafka.Internal.Setup (getRdKafkaConf, Callback(..))
import Kafka.Types (KafkaError(..), KafkaLogLevel(..), Millis(..), OAuthBearerToken(..))

-- | Add a callback for errors.
--
-- ==== __Examples__
--
-- Basic usage:
--
-- > 'setCallback' ('errorCallback' myErrorCallback)
-- >
-- > myErrorCallback :: 'KafkaError' -> String -> IO ()
-- > myErrorCallback kafkaError message = print $ show kafkaError <> "|" <> message
errorCallback :: (KafkaError -> String -> IO ()) -> Callback
errorCallback callback =
  let realCb _ err = callback (KafkaResponseError err)
  in Callback $ \k -> rdKafkaConfSetErrorCb (getRdKafkaConf k) realCb

-- | Add a callback for logs.
--
-- ==== __Examples__
--
-- Basic usage:
--
-- > 'setCallback' ('logCallback' myLogCallback)
-- >
-- > myLogCallback :: 'KafkaLogLevel' -> String -> String -> IO ()
-- > myLogCallback level facility message = print $ show level <> "|" <> facility <> "|" <> message
logCallback :: (KafkaLogLevel -> String -> String -> IO ()) -> Callback
logCallback callback =
  let realCb _ = callback . toEnum
  in Callback $ \k -> rdKafkaConfSetLogCb (getRdKafkaConf k) realCb

-- | Add a callback for stats. The passed ByteString contains an UTF-8 encoded JSON document and can e.g. be parsed using Data.Aeson.decodeStrict. For more information about the content of the JSON document see <https://github.com/edenhill/librdkafka/blob/master/STATISTICS.md>.
--
-- ==== __Examples__
--
-- Basic usage:
--
-- > 'setCallback' ('statsCallback' myStatsCallback)
-- >
-- > myStatsCallback :: String -> IO ()
-- > myStatsCallback stats = print $ show stats
statsCallback :: (ByteString -> IO ()) -> Callback
statsCallback callback =
  let realCb _ = callback
  in Callback $ \k -> rdKafkaConfSetStatsCb (getRdKafkaConf k) realCb

-- | Add a callback that supplies SASL/OAUTHBEARER tokens. Needs @sasl.mechanism=OAUTHBEARER@.
--
-- librdkafka calls it for a token before the first broker connection, and again before the
-- current token expires. The argument is the value of the @sasl.oauthbearer.config@ property,
-- if set. Return 'Left' with a reason when no token can be made: librdkafka reports it through
-- 'errorCallback' and asks again later.
--
-- With the threaded runtime it runs on librdkafka's background thread, not while the client
-- polls, so the token is refreshed even when an idle client does not poll. Without it, it runs
-- while the client polls, like other callbacks. Either way, keep it quick.
-- Use 'oauthbearerTokenRefreshCallback'' to turn the background thread off.
--
-- ==== __Examples__
--
-- Basic usage:
--
-- > 'setCallback' ('oauthbearerTokenRefreshCallback' myTokenCallback)
-- >
-- > myTokenCallback :: Maybe ByteString -> IO (Either Text OAuthBearerToken)
-- > myTokenCallback _ = Right <$> fetchToken
oauthbearerTokenRefreshCallback :: (Maybe ByteString -> IO (Either Text OAuthBearerToken)) -> Callback
oauthbearerTokenRefreshCallback = oauthbearerTokenRefreshCallback' True

-- | Like 'oauthbearerTokenRefreshCallback', but 'False' turns the background thread off: the
-- token is then refreshed only while the client polls, so it can expire on an idle client.
oauthbearerTokenRefreshCallback' :: Bool -> (Maybe ByteString -> IO (Either Text OAuthBearerToken)) -> Callback
oauthbearerTokenRefreshCallback' useBackgroundThread callback =
  Callback $ \k -> do
    rdKafkaConfSetOAuthBearerTokenRefreshCb (getRdKafkaConf k) realCb
    -- a queue of its own, which newProducer and newConsumer hand to the background thread;
    -- only the threaded runtime can take calls from librdkafka's own threads
    when (useBackgroundThread && rtsSupportsBoundThreads) $ rdKafkaConfEnableSaslQueue (getRdKafkaConf k)
  where
    realCb kafkaPtr config = do
      -- an exception escaping into librdkafka would kill the process
      result <- try (callback config) :: IO (Either SomeException (Either Text OAuthBearerToken))
      case result of
        Left e -> setFailure kafkaPtr (Text.pack (displayException e))
        Right (Left reason) -> setFailure kafkaPtr reason
        Right (Right token) -> do
          err <- rdKafkaOAuthBearerSetToken kafkaPtr (obtValue token) (unMillis (obtExpiry token)) (obtPrincipal token) (obtExtensions token)
          mapM_ (setFailure kafkaPtr) err
    -- librdkafka rejects an empty reason, which would leave the failure unreported
    setFailure kafkaPtr reason =
      rdKafkaOAuthBearerSetTokenFailure kafkaPtr (if Text.null reason then "token refresh failed" else reason)
