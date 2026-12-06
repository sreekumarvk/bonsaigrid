use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

const MAX_ACTIVE_TXNS: usize = 65_536;
const MAX_TXN_MUTATIONS: usize = 65_536;

pub enum Mutation {
    Put(String, Vec<u8>, Vec<u8>), // map_name, key, value
    Remove(String, Vec<u8>),       // map_name, key
}

pub enum AppliedMutation {
    Put {
        map: String,
        key: Vec<u8>,
        value: Vec<u8>,
        old: Option<Vec<u8>>,
    },
    Remove {
        map: String,
        key: Vec<u8>,
        old: Option<Vec<u8>>,
    },
}

pub struct TransactionContext {
    pub uuid: (i64, i64),
    pub mutations: Vec<Mutation>,
}

pub struct TransactionService {
    contexts: Mutex<HashMap<(i64, i64), TransactionContext>>,
    next_id: AtomicI64,
}

impl TransactionService {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            contexts: Mutex::new(HashMap::new()),
            next_id: AtomicI64::new(1),
        })
    }

    pub fn try_begin(&self) -> Option<(i64, i64)> {
        let mut g = self.contexts.lock().unwrap();
        if g.len() >= MAX_ACTIVE_TXNS {
            return None;
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let uuid = (id, id);
        g.insert(
            uuid,
            TransactionContext {
                uuid,
                mutations: Vec::new(),
            },
        );
        Some(uuid)
    }

    pub fn begin(&self) -> (i64, i64) {
        self.try_begin().unwrap_or((0, 0))
    }

    pub fn buffer_put(&self, txn_id: (i64, i64), map: String, key: Vec<u8>, value: Vec<u8>) {
        if let Some(ctx) = self.contexts.lock().unwrap().get_mut(&txn_id) {
            if ctx.mutations.len() < MAX_TXN_MUTATIONS {
                ctx.mutations.push(Mutation::Put(map, key, value));
            }
        }
    }

    pub fn buffer_remove(&self, txn_id: (i64, i64), map: String, key: Vec<u8>) {
        if let Some(ctx) = self.contexts.lock().unwrap().get_mut(&txn_id) {
            if ctx.mutations.len() < MAX_TXN_MUTATIONS {
                ctx.mutations.push(Mutation::Remove(map, key));
            }
        }
    }

    pub fn try_commit_returning(
        &self,
        txn_id: (i64, i64),
        store: &store::Store,
    ) -> Result<Option<Vec<AppliedMutation>>, store::MemoryLimitExceeded> {
        self.try_commit_returning_partial(txn_id, store)
            .map_err(|(e, _)| e)
    }

    pub(crate) fn try_commit_returning_partial(
        &self,
        txn_id: (i64, i64),
        store: &store::Store,
    ) -> Result<Option<Vec<AppliedMutation>>, (store::MemoryLimitExceeded, Vec<AppliedMutation>)>
    {
        let Some(ctx) = self.contexts.lock().unwrap().remove(&txn_id) else {
            return Ok(None);
        };
        let mut applied = Vec::with_capacity(ctx.mutations.len());
        for m in ctx.mutations {
            match m {
                Mutation::Put(map, key, value) => {
                    let old = match store.try_put(&map, key.clone(), value.clone()) {
                        Ok(old) => old,
                        Err(e) => return Err((e, applied)),
                    };
                    applied.push(AppliedMutation::Put {
                        map,
                        key,
                        value,
                        old,
                    });
                }
                Mutation::Remove(map, key) => {
                    let old = store.remove(&map, &key);
                    applied.push(AppliedMutation::Remove { map, key, old });
                }
            }
        }
        Ok(Some(applied))
    }

    pub fn commit_returning(
        &self,
        txn_id: (i64, i64),
        store: &store::Store,
    ) -> Option<Vec<AppliedMutation>> {
        let ctx = self.contexts.lock().unwrap().remove(&txn_id)?;
        let mut applied = Vec::with_capacity(ctx.mutations.len());
        for m in ctx.mutations {
            match m {
                Mutation::Put(map, key, value) => {
                    let old = store.put(&map, key.clone(), value.clone());
                    applied.push(AppliedMutation::Put {
                        map,
                        key,
                        value,
                        old,
                    });
                }
                Mutation::Remove(map, key) => {
                    let old = store.remove(&map, &key);
                    applied.push(AppliedMutation::Remove { map, key, old });
                }
            }
        }
        Some(applied)
    }

    pub fn commit(&self, txn_id: (i64, i64), store: &store::Store) -> bool {
        self.commit_returning(txn_id, store).is_some()
    }

    pub fn rollback(&self, txn_id: (i64, i64)) {
        self.contexts.lock().unwrap().remove(&txn_id);
    }
}
