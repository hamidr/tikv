// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::ops::Range;

use api_version::KvFormat;
use async_trait::async_trait;
use coprocessor_plugin_api::*;
use futures::channel::oneshot::Canceled;
use kvproto::kvrpcpb::Context;
use protobuf::Message;
use tikv_util::future::paired_future_callback;
use txn_types::{Key as TxnKey, TimeStamp};

use crate::storage::{
    self, Engine, Storage,
    errors::extract_kv_pairs,
    kv::{Error as KvError, ErrorInner as KvErrorInner},
    lock_manager::LockManager,
};

/// Implementation of the [`RawStorage`] trait.
///
/// It wraps TiKV's [`Storage`] into an API that is exposed to coprocessor
/// plugins. The `RawStorageImpl` should be constructed for every invocation of
/// a [`CoprocessorPlugin`] as it wraps a [`Context`] that is unique for every
/// request.
pub struct RawStorageImpl<'a, E: Engine, L: LockManager, F: KvFormat> {
    context: Context,
    storage: &'a Storage<E, L, F>,
}

impl<'a, E: Engine, L: LockManager, F: KvFormat> RawStorageImpl<'a, E, L, F> {
    /// Constructs a new `RawStorageImpl` that wraps a given [`Context`] and
    /// [`Storage`].
    pub fn new(context: Context, storage: &'a Storage<E, L, F>) -> Self {
        RawStorageImpl { context, storage }
    }
}

#[async_trait(?Send)]
impl<E: Engine, L: LockManager, F: KvFormat> RawStorage for RawStorageImpl<'_, E, L, F> {
    async fn get(&self, key: Key) -> PluginResult<Option<Value>> {
        let ctx = self.context.clone();

        let res = self.storage.raw_get(ctx, String::new(), key);

        let value = res.await.map_err(PluginErrorShim::from)?;
        Ok(value)
    }

    async fn batch_get(&self, keys: Vec<Key>) -> PluginResult<Vec<KvPair>> {
        let ctx = self.context.clone();

        let res = self.storage.raw_batch_get(ctx, String::new(), keys);

        let v = res.await.map_err(PluginErrorShim::from)?;
        let kv_pairs = extract_kv_pairs(Ok(v))
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect();
        Ok(kv_pairs)
    }

    async fn scan(&self, key_range: Range<Key>) -> PluginResult<Vec<KvPair>> {
        let ctx = self.context.clone();
        let key_only = false;
        let reverse = false;

        let res = self.storage.raw_scan(
            ctx,
            String::new(),
            key_range.start,
            Some(key_range.end),
            usize::MAX,
            key_only,
            reverse,
        );

        let v = res.await.map_err(PluginErrorShim::from)?;
        let values = extract_kv_pairs(Ok(v))
            .into_iter()
            .map(|kv| (kv.key, kv.value))
            .collect();
        Ok(values)
    }

    async fn put(&self, key: Key, value: Value) -> PluginResult<()> {
        let ctx = self.context.clone();
        let ttl = 0; // unlimited
        let (cb, f) = paired_future_callback();

        let res = self
            .storage
            .raw_put(ctx, String::new(), key, value, ttl, cb);

        match res {
            Err(e) => Err(e),
            Ok(_) => f.await.map_err(PluginErrorShim::from)?,
        }
        .map_err(PluginErrorShim::from)?;
        Ok(())
    }

    async fn batch_put(&self, kv_pairs: Vec<KvPair>) -> PluginResult<()> {
        let ctx = self.context.clone();
        let ttls = vec![0; kv_pairs.len()]; // unlimited
        let (cb, f) = paired_future_callback();

        let res = self
            .storage
            .raw_batch_put(ctx, String::new(), kv_pairs, ttls, cb);

        match res {
            Err(e) => Err(e),
            Ok(_) => f.await.map_err(PluginErrorShim::from)?,
        }
        .map_err(PluginErrorShim::from)?;
        Ok(())
    }

    async fn delete(&self, key: Key) -> PluginResult<()> {
        let ctx = self.context.clone();
        let (cb, f) = paired_future_callback();

        let res = self.storage.raw_delete(ctx, String::new(), key, cb);

        match res {
            Err(e) => Err(e),
            Ok(_) => f.await.map_err(PluginErrorShim::from)?,
        }
        .map_err(PluginErrorShim::from)?;
        Ok(())
    }

    async fn batch_delete(&self, keys: Vec<Key>) -> PluginResult<()> {
        let ctx = self.context.clone();
        let (cb, f) = paired_future_callback();

        let res = self.storage.raw_batch_delete(ctx, String::new(), keys, cb);

        match res {
            Err(e) => Err(e),
            Ok(_) => f.await.map_err(PluginErrorShim::from)?,
        }
        .map_err(PluginErrorShim::from)?;
        Ok(())
    }

    async fn delete_range(&self, key_range: Range<Key>) -> PluginResult<()> {
        let ctx = self.context.clone();

        let (cb, f) = paired_future_callback();

        let res =
            self.storage
                .raw_delete_range(ctx, String::new(), key_range.start, key_range.end, cb);

        match res {
            Err(e) => Err(e),
            Ok(_) => f.await.map_err(PluginErrorShim::from)?,
        }
        .map_err(PluginErrorShim::from)?;
        Ok(())
    }
}

#[async_trait(?Send)]
impl<E: Engine, L: LockManager, F: KvFormat> MvccStorage for RawStorageImpl<'_, E, L, F> {
    async fn mvcc_get(&self, key: Key, start_ts: u64) -> PluginResult<Option<Value>> {
        let ctx = self.context.clone();
        let (val, _stats) = self
            .storage
            .get(ctx, TxnKey::from_raw(&key), TimeStamp::new(start_ts))
            .await
            .map_err(PluginErrorShim::from)?;
        Ok(val)
    }

    async fn mvcc_batch_get(&self, keys: Vec<Key>, start_ts: u64) -> PluginResult<Vec<KvPair>> {
        let ctx = self.context.clone();
        let txn_keys = keys.iter().map(|k| TxnKey::from_raw(k)).collect();
        let (items, _stats) = self
            .storage
            .batch_get(ctx, txn_keys, TimeStamp::new(start_ts), false)
            .await
            .map_err(PluginErrorShim::from)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let (k, entry) = item.map_err(PluginErrorShim::from)?;
            out.push((k, entry.value));
        }
        Ok(out)
    }

    async fn mvcc_scan(
        &self,
        key_range: Range<Key>,
        start_ts: u64,
        limit: usize,
    ) -> PluginResult<Vec<KvPair>> {
        let mut ctx = self.context.clone();
        ctx.set_priority(kvproto::kvrpcpb::CommandPri::Low);
        let start_key = TxnKey::from_raw(&key_range.start);
        let end_key = if key_range.end.is_empty() {
            None
        } else {
            Some(TxnKey::from_raw(&key_range.end))
        };
        let items = self
            .storage
            .scan(
                ctx,
                start_key,
                end_key,
                limit,
                0,
                TimeStamp::new(start_ts),
                false,
                false,
            )
            .await
            .map_err(PluginErrorShim::from)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let pair = item.map_err(PluginErrorShim::from)?;
            out.push(pair);
        }
        Ok(out)
    }
}

/// Helper struct for converting between [`storage::errors::Error`] and
/// [`coprocessor_plugin_api::PluginError`].
struct PluginErrorShim(PluginError);

impl From<PluginErrorShim> for PluginError {
    fn from(err_shim: PluginErrorShim) -> Self {
        err_shim.0
    }
}

impl From<storage::errors::Error> for PluginErrorShim {
    fn from(error: storage::errors::Error) -> Self {
        let inner = match *error.0 {
            // Key not in region
            storage::errors::ErrorInner::Kv(KvError(box KvErrorInner::Request(ref req_err)))
                if req_err.has_key_not_in_region() =>
            {
                let key_err = req_err.get_key_not_in_region();
                PluginError::KeyNotInRegion {
                    key: key_err.get_key().to_owned(),
                    region_id: key_err.get_region_id(),
                    start_key: key_err.get_start_key().to_owned(),
                    end_key: key_err.get_end_key().to_owned(),
                }
            }
            // Timeout
            storage::errors::ErrorInner::Kv(KvError(box KvErrorInner::Timeout(duration))) => {
                PluginError::Timeout(duration)
            }
            // Other errors: surface MVCC LockInfo when not a RegionError, else pass through
            // inside `storage::Result<()>` so `extract_region_error` can downcast it.
            _ => {
                if storage::errors::extract_region_error_from_error(&error).is_none() {
                    let key_err = storage::errors::extract_key_error(&error);
                    if key_err.has_locked() {
                        if let Ok(bytes) = key_err.get_locked().write_to_bytes() {
                            return PluginErrorShim(PluginError::Locked(bytes));
                        }
                    }
                }
                PluginError::Other(
                    format!("{}", &error),
                    Box::new(storage::Result::<()>::Err(error)),
                )
            }
        };
        PluginErrorShim(inner)
    }
}

impl From<Canceled> for PluginErrorShim {
    fn from(_c: Canceled) -> Self {
        PluginErrorShim(PluginError::Canceled)
    }
}

#[cfg(test)]
mod test {
    use api_version::ApiV2;
    use kvproto::kvrpcpb::{ApiVersion, Context};

    use super::*;
    use crate::storage::{TestStorageBuilder, lock_manager::MockLockManager};

    #[tokio::test]
    async fn test_storage_api() {
        let storage = TestStorageBuilder::<_, _, ApiV2>::new(MockLockManager::new())
            .build()
            .unwrap();
        let ctx = Context {
            api_version: ApiVersion::V2,
            ..Default::default()
        };

        let raw_storage = RawStorageImpl::new(ctx, &storage);

        let key = b"r\0k1".to_vec();
        let val1 = vec![42];
        let val2 = vec![43];

        // Put
        raw_storage.put(key.clone(), val1.clone()).await.unwrap();

        // Get
        let r = raw_storage.get(key.clone()).await.unwrap();
        assert_eq!(r, Some(val1.clone()));

        // Put overwrite
        raw_storage.put(key.clone(), val2.clone()).await.unwrap();
        let r = raw_storage.get(key.clone()).await.unwrap();
        assert_eq!(r, Some(val2.clone()));

        // Delete
        raw_storage.delete(key.clone()).await.unwrap();

        // Get non-existent
        let r = raw_storage.get(key.clone()).await.unwrap();
        assert_eq!(r, None);
    }

    #[tokio::test]
    async fn test_storage_api_batch() {
        let storage = TestStorageBuilder::<_, _, ApiV2>::new(MockLockManager::new())
            .build()
            .unwrap();
        let ctx = Context {
            api_version: ApiVersion::V2,
            ..Default::default()
        };

        let raw_storage = RawStorageImpl::new(ctx, &storage);

        let keys = vec![b"r\0k1".to_vec(), b"r\0k4".to_vec(), b"r\0k8".to_vec()];
        let values = vec![42, 99, 128].into_iter().map(|v| vec![v]);
        let non_existing_key = vec![b"r\0k3".to_vec()];

        let full_scan = Range {
            start: b"r\x00".to_vec(),
            end: b"r\x01".to_vec(),
        };

        // Batch put
        raw_storage
            .batch_put(keys.clone().into_iter().zip(values.clone()).collect())
            .await
            .unwrap();

        // Batch get
        let r = raw_storage
            .batch_get(keys.clone().into_iter().take(2).collect())
            .await
            .unwrap();
        assert_eq!(
            r,
            keys.clone()
                .into_iter()
                .take(2)
                .zip(values.clone())
                .collect::<Vec<(Vec<u8>, Vec<u8>)>>()
        );

        // Batch get (one non-existent)
        let r = raw_storage
            .batch_get(
                keys.clone()
                    .into_iter()
                    .take(1)
                    .chain(non_existing_key.clone())
                    .collect(),
            )
            .await
            .unwrap();
        assert_eq!(
            r,
            keys.clone()
                .into_iter()
                .take(1)
                .zip(values.clone())
                .collect::<Vec<(Vec<u8>, Vec<u8>)>>()
        );

        // Full scan
        let r = raw_storage.scan(full_scan.clone()).await.unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(
            r,
            keys.clone()
                .into_iter()
                .zip(values.clone())
                .collect::<Vec<(Vec<u8>, Vec<u8>)>>()
        );

        // Batch delete (one non-existent)
        raw_storage
            .batch_delete(
                keys.clone()
                    .into_iter()
                    .take(2)
                    .chain(non_existing_key.clone())
                    .collect(),
            )
            .await
            .unwrap();
        let r = raw_storage.scan(full_scan.clone()).await.unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!(
            r,
            keys.clone()
                .into_iter()
                .skip(2)
                .zip(values.clone().skip(2))
                .collect::<Vec<(Vec<u8>, Vec<u8>)>>()
        );

        // Batch put (one overwrite)
        raw_storage
            .batch_put(keys.clone().into_iter().zip(values.clone()).collect())
            .await
            .unwrap();
        let r = raw_storage.scan(full_scan.clone()).await.unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(
            r,
            keys.clone()
                .into_iter()
                .zip(values.clone())
                .collect::<Vec<(Vec<u8>, Vec<u8>)>>()
        );

        // Delete range (all)
        raw_storage.delete_range(full_scan.clone()).await.unwrap();
        let r = raw_storage.scan(full_scan.clone()).await.unwrap();
        assert_eq!(r.len(), 0);
    }

    #[tokio::test]
    async fn test_mvcc_storage_api_and_lock_surfacing() {
        use api_version::ApiV1;
        use kvproto::kvrpcpb::LockInfo;
        use txn_types::Mutation;

        let storage = TestStorageBuilder::<_, _, ApiV1>::new(MockLockManager::new())
            .build()
            .unwrap();
        let ctx = Context::default();

        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                crate::storage::txn::commands::Prewrite::new(
                    vec![
                        Mutation::make_put(TxnKey::from_raw(b"k1"), b"v1".to_vec()),
                        Mutation::make_put(TxnKey::from_raw(b"k2"), b"v2".to_vec()),
                    ],
                    b"k1".to_vec(),
                    TimeStamp::new(10),
                    1000,
                    false,
                    2,
                    TimeStamp::zero(),
                    TimeStamp::zero(),
                    None,
                    false,
                    kvproto::kvrpcpb::AssertionLevel::Off,
                    ctx.clone(),
                ),
                cb,
            )
            .unwrap();
        f.await.unwrap().unwrap();

        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                crate::storage::txn::commands::Commit::new(
                    vec![TxnKey::from_raw(b"k1"), TxnKey::from_raw(b"k2")],
                    TimeStamp::new(10),
                    TimeStamp::new(15),
                    ctx.clone(),
                ),
                cb,
            )
            .unwrap();
        f.await.unwrap().unwrap();

        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                crate::storage::txn::commands::Prewrite::new(
                    vec![Mutation::make_put(TxnKey::from_raw(b"k1"), b"v1_new".to_vec())],
                    b"k1".to_vec(),
                    TimeStamp::new(20),
                    1000,
                    false,
                    1,
                    TimeStamp::zero(),
                    TimeStamp::zero(),
                    None,
                    false,
                    kvproto::kvrpcpb::AssertionLevel::Off,
                    ctx.clone(),
                ),
                cb,
            )
            .unwrap();
        f.await.unwrap().unwrap();

        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                crate::storage::txn::commands::Commit::new(
                    vec![TxnKey::from_raw(b"k1")],
                    TimeStamp::new(20),
                    TimeStamp::new(25),
                    ctx.clone(),
                ),
                cb,
            )
            .unwrap();
        f.await.unwrap().unwrap();

        let mvcc = RawStorageImpl::new(ctx.clone(), &storage);

        assert_eq!(mvcc.mvcc_get(b"k1".to_vec(), 16).await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(mvcc.mvcc_get(b"k1".to_vec(), 26).await.unwrap(), Some(b"v1_new".to_vec()));
        assert_eq!(mvcc.mvcc_get(b"k1".to_vec(), 14).await.unwrap(), None);

        let batch = mvcc
            .mvcc_batch_get(vec![b"k1".to_vec(), b"k2".to_vec()], 16)
            .await
            .unwrap();
        assert_eq!(batch, vec![(b"k1".to_vec(), b"v1".to_vec()), (b"k2".to_vec(), b"v2".to_vec())]);

        let scanned = mvcc
            .mvcc_scan(b"k0".to_vec()..b"k9".to_vec(), 26, 10)
            .await
            .unwrap();
        assert_eq!(
            scanned,
            vec![
                (b"k1".to_vec(), b"v1_new".to_vec()),
                (b"k2".to_vec(), b"v2".to_vec()),
            ]
        );

        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                crate::storage::txn::commands::Prewrite::new(
                    vec![Mutation::make_put(TxnKey::from_raw(b"k2"), b"v2_locked".to_vec())],
                    b"k2".to_vec(),
                    TimeStamp::new(30),
                    1000,
                    false,
                    1,
                    TimeStamp::zero(),
                    TimeStamp::zero(),
                    None,
                    false,
                    kvproto::kvrpcpb::AssertionLevel::Off,
                    ctx,
                ),
                cb,
            )
            .unwrap();
        f.await.unwrap().unwrap();

        let err = mvcc.mvcc_get(b"k2".to_vec(), 35).await.unwrap_err();
        match err {
            PluginError::Locked(bytes) => {
                let lock = LockInfo::parse_from_bytes(&bytes).expect("valid protobuf LockInfo");
                assert_eq!(lock.get_key(), b"k2");
                assert_eq!(lock.get_lock_version(), 30);
            }
            other => panic!("expected PluginError::Locked, got {other:?}"),
        }

        let scan_err = mvcc
            .mvcc_scan(b"k0".to_vec()..b"k9".to_vec(), 35, 10)
            .await
            .unwrap_err();
        assert!(matches!(scan_err, PluginError::Locked(_)));
    }
}
