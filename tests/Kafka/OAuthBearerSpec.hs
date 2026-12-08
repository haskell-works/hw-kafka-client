{-# LANGUAGE OverloadedStrings #-}
module Kafka.OAuthBearerSpec
( spec
) where

import Control.Concurrent      (threadDelay)
import Control.Concurrent.MVar (MVar, newEmptyMVar, tryPutMVar, tryReadMVar)
import Control.Exception       (throwIO)
import Control.Monad           (void, when)
import Data.ByteString         (ByteString)
import Data.List               (isInfixOf)
import Data.Text               (Text)
import qualified Data.Map      as Map
import Kafka.Producer
import Test.Hspec

-- Nothing listens on this port: librdkafka asks for a token at startup, before any broker is reached.
unreachableBroker :: BrokerAddress
unreachableBroker = "localhost:9"

-- 2100-01-01, so the token is never expired while the test runs.
farFuture :: Millis
farFuture = Millis 4102444800000

validToken :: OAuthBearerToken
validToken = OAuthBearerToken
  { obtValue      = "test-token"
  , obtExpiry     = farFuture
  , obtPrincipal  = "test-principal"
  , obtExtensions = [("traceId", "abc")]
  }

oauthProducer :: (Maybe ByteString -> IO (Either Text OAuthBearerToken)) -> (String -> IO ()) -> IO KafkaProducer
oauthProducer = oauthProducerWith . oauthbearerTokenRefreshCallback

oauthProducerWith :: Callback -> (String -> IO ()) -> IO KafkaProducer
oauthProducerWith refreshCallback onError = do
  result <- newProducer $ brokersList [unreachableBroker]
                        <> logLevel KafkaLogEmerg
                        <> extraProps (Map.fromList [ ("security.protocol", "SASL_PLAINTEXT")
                                                    , ("sasl.mechanism", "OAUTHBEARER")
                                                    , ("sasl.oauthbearer.config", "test-config")
                                                    ])
                        <> setCallback refreshCallback
                        <> setCallback (errorCallback (\_ message -> onError message))
  either (fail . show) pure result

testRecord :: ProducerRecord
testRecord = ProducerRecord
  { prTopic     = "test-topic"
  , prPartition = UnassignedPartition
  , prKey       = Nothing
  , prValue     = Just "x"
  , prHeaders   = mempty
  }

-- Callbacks only run while the client polls, and producing a message polls.
pollUntilSet :: KafkaProducer -> MVar a -> IO (Maybe a)
pollUntilSet producer var = go (50 :: Int)
  where
    go 0 = pure Nothing
    go n = do
      _ <- produceMessage producer testRecord
      tryReadMVar var >>= maybe (threadDelay 100000 >> go (n - 1)) (pure . Just)

-- Waits without producing, so only librdkafka's background thread can run the callback.
waitWithoutPolling :: MVar a -> IO (Maybe a)
waitWithoutPolling var = go (50 :: Int)
  where
    go 0 = pure Nothing
    go n = tryReadMVar var >>= maybe (threadDelay 100000 >> go (n - 1)) (pure . Just)

-- Waits for an error containing the given text, skipping broker connection errors.
pollForError :: (Maybe ByteString -> IO (Either Text OAuthBearerToken)) -> String -> IO (Maybe String)
pollForError tokenCallback expected = do
  matching <- newEmptyMVar
  producer <- oauthProducer tokenCallback (\message -> when (expected `isInfixOf` message) (void (tryPutMVar matching message)))
  pollUntilSet producer matching

spec :: Spec
spec = describe "Kafka.Callbacks.oauthbearerTokenRefreshCallback" $ do
  it "is called with the sasl.oauthbearer.config value" $ do
    seenConfig <- newEmptyMVar
    producer   <- oauthProducer (\config -> tryPutMVar seenConfig config >> pure (Right validToken)) (const (pure ()))
    pollUntilSet producer seenConfig `shouldReturn` Just (Just "test-config")

  it "is called without the client polling" $ do
    called   <- newEmptyMVar
    producer <- oauthProducer (\_ -> tryPutMVar called () >> pure (Right validToken)) (const (pure ()))
    waitWithoutPolling called `shouldReturn` Just ()
    closeProducer producer

  it "is called only while the client polls when the background thread is off" $ do
    called   <- newEmptyMVar
    producer <- oauthProducerWith (oauthbearerTokenRefreshCallback' False (\_ -> tryPutMVar called () >> pure (Right validToken))) (const (pure ()))
    waitWithoutPolling called `shouldReturn` Nothing
    pollUntilSet producer called `shouldReturn` Just ()

  it "accepts a valid token" $ do
    called <- newEmptyMVar
    result <- pollForError (\_ -> tryPutMVar called () >> pure (Right validToken)) "OAUTHBEARER"
    result `shouldBe` Nothing
    tryReadMVar called `shouldReturn` Just ()

  it "reports a Left reason as an error" $
    pollForError (\_ -> pure (Left "no credentials")) "no credentials"
      `shouldReturn` Just "Failed to acquire SASL OAUTHBEARER token: no credentials"

  it "reports an exception from the callback as an error" $ do
    result <- pollForError (\_ -> throwIO (userError "boom")) "boom"
    result `shouldSatisfy` maybe False ("boom" `isInfixOf`)

  it "reports a token librdkafka rejects as an error" $ do
    result <- pollForError (\_ -> pure (Right validToken { obtExpiry = Millis 1 })) "unexpired"
    result `shouldSatisfy` maybe False ("unexpired" `isInfixOf`)
