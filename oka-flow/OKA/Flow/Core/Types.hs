{-# LANGUAGE MonoLocalBinds #-}
-- |
-- Basic data types sued for definition of dataflow graph.
module OKA.Flow.Core.Types
  ( -- * Dataflow graph handles
    Result(..)
  , Phony(..)
  , AResult
  , APhony
    -- * Store path
  , Hash(..)
  , hashFromString
  , hashFromText
  , StorePath(..)
  , storePath
    -- * Flow parameters
  , Output(..)
  , ParamFlow(..)
  , SomeFlow(..)
  , SomePhony(..)
  , IsDataflow(..)
  , IsPhony(..)
  , BasicFlow(..)
    -- * Exceptions
  , DependencyFailed(..)
  ) where

import Control.Exception
import Data.Aeson             qualified as JSON
import Data.ByteString        (ByteString)
import Data.ByteString.Char8  qualified as BC8
import Data.ByteString.Base16 qualified as Base16
import Data.Text              qualified as T
import Data.Text.Encoding     qualified as T
import System.FilePath        ((</>))

import OKA.Metadata
import OKA.Flow.Core.S
import OKA.Flow.Core.Result



----------------------------------------------------------------
-- Paths in store
----------------------------------------------------------------

-- | SHA1 hash
newtype Hash = Hash ByteString
  deriving newtype (Eq,Ord)

instance Show Hash where
  show (Hash hash) = show $ BC8.unpack $ Base16.encode hash

hashFromString :: FilePath -> Maybe Hash
hashFromString = hashFromText . T.pack

hashFromText :: T.Text -> Maybe Hash
hashFromText b16
  | Right hash <- Base16.decode (T.encodeUtf8 b16)
  , BC8.length hash == 20
  = Just (Hash hash)
  | otherwise
  = Nothing

-- | Path in nix-like storage.
data StorePath = StorePath
  { name :: String
  , hash :: Hash
  }
  deriving stock (Show,Eq,Ord)

instance JSON.ToJSON StorePath where
  toJSON = JSON.toJSON . storePath

instance JSON.FromJSON StorePath where
  parseJSON = JSON.withText "StorePath" $ \str ->
    case T.split (=='/') str of
      [path,hash_b16] -> do
        hash <- JSON.parseJSON $ JSON.String hash_b16
        pure $ StorePath (T.unpack path) hash
      _     -> fail "Invalid StorePath"

instance JSON.ToJSON Hash where
  toJSON (Hash hash) = JSON.toJSON $ BC8.unpack $ Base16.encode hash
instance JSON.FromJSON Hash where
  parseJSON = JSON.withText "Hash" $ \hash_b16 ->
    case hashFromText hash_b16 of
      Just hash -> pure hash
      Nothing   -> fail "Hash: invalid hash"


-- | Compute file name of directory in nix-like store.
storePath :: StorePath -> FilePath
storePath (StorePath nm (Hash hash)) = nm </> BC8.unpack (Base16.encode hash)

----------------------------------------------------------------
-- Calling Flows
----------------------------------------------------------------

data Output r a where
  OutputRes   :: a -> Output Result a
  OutputPhony ::      Output Phony  a
  
deriving stock instance Functor     (Output r)
deriving stock instance Foldable    (Output r)
deriving stock instance Traversable (Output r)

-- | Parameters for a standard flow
data ParamFlow r a = ParamFlow
  { meta :: Metadata
  , args :: S a
  , out  :: Output r FilePath
  }
  deriving stock (Functor,Foldable,Traversable)


-- | Action to be execute by dataflow either normal or phony.
newtype SomeFlow = SomeFlow ((AResult -> FilePath) -> ParamFlow Result AResult -> IO ())
  deriving newtype (Semigroup, Monoid)

-- | Action to be executed for phony dataflow.
newtype SomePhony = SomePhony ((AResult -> FilePath) -> ParamFlow Phony AResult -> IO ())
  deriving newtype (Semigroup, Monoid)


-- | Values that describe action which should be executed in single
--   flow
class IsDataflow a where
  toDataflow :: a -> SomeFlow

-- | Values that describe action which should be executed in single
--   phony flow
class IsPhony a where
  toPhony :: a -> SomePhony

instance IsDataflow SomeFlow  where toDataflow = id
instance IsPhony    SomePhony where toPhony    = id


newtype BasicFlow r = BasicFlow (ParamFlow r FilePath -> IO ())

instance (r ~ Result) => IsDataflow (BasicFlow r) where
  toDataflow (BasicFlow f) = SomeFlow $ \oracle -> f . fmap oracle

instance (r ~ Phony) => IsPhony (BasicFlow r) where
  toPhony (BasicFlow f) = SomePhony $ \oracle -> f . fmap oracle

instance IsDataflow a => IsDataflow [a] where
  toDataflow = foldMap toDataflow

instance IsDataflow a => IsDataflow (Maybe a) where
  toDataflow = foldMap toDataflow

instance (IsDataflow a, IsDataflow b) => IsDataflow (a,b) where
  toDataflow (a,b)
    =  toDataflow a
    <> toDataflow b

instance (IsDataflow a, IsDataflow b, IsDataflow c) => IsDataflow (a,b,c) where
  toDataflow (a,b,c)
    =  toDataflow a
    <> toDataflow b
    <> toDataflow c

----------------------------------------------------------------

data DependencyFailed = DependencyFailed
  deriving stock Show

instance Exception DependencyFailed
