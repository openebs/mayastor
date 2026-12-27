use io_engine_api::v1::{
    common::Pagination,
    replica::{ListReplicaOptions, ListReplicasPageResponse, Replica},
};
use prost::{encoding, Message};
use std::{
    collections::hash_map::{DefaultHasher, RandomState},
    hash::{BuildHasher, Hash, Hasher},
};
use tonic::Status;

const DEFAULT_PAGE_SIZE: u64 = 4096;
// Tonic's default decoding limit applies to the entire protobuf message.
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

// LVM volume identifiers are local to a pool.
type Key = (i32, String, String);

pub(super) struct Page {
    limit: u64,
    after: Option<Key>,
    scope: DefaultHasher,
}

impl Page {
    pub(super) fn new(
        tokens: &RandomState,
        options: &ListReplicaOptions,
        pagination: Pagination,
    ) -> Result<Self, Status> {
        let mut scope = tokens.build_hasher();
        options.encode_to_vec().hash(&mut scope);
        let mut page = Self {
            limit: match pagination.page_size {
                0 => DEFAULT_PAGE_SIZE,
                n => n,
            },
            after: None,
            scope,
        };
        if !pagination.page_token.is_empty() {
            let invalid = || Status::invalid_argument("Invalid replica page token for this query");
            let (key, tag): (Key, u64) =
                serde_json::from_slice(&pagination.page_token).map_err(|_| invalid())?;
            if page.tag(&key) != tag {
                return Err(invalid());
            }
            page.after = Some(key);
        }
        Ok(page)
    }

    fn tag(&self, key: &Key) -> u64 {
        let mut hash = self.scope.clone();
        key.hash(&mut hash);
        hash.finish()
    }

    pub(super) fn includes(&self, key: &Key) -> bool {
        self.after.as_ref().is_none_or(|after| key > after)
    }

    pub(super) fn build(
        self,
        mut candidates: Vec<(Key, impl Into<Replica>)>,
    ) -> Result<ListReplicasPageResponse, Status> {
        // Only sort the requested prefix and fetch expensive replica properties
        // (including snapshot space usage) as entries are added to the page.
        let remaining = candidates.len();
        if remaining as u64 > self.limit {
            let limit = self.limit as usize;
            candidates.select_nth_unstable_by(limit, |a, b| a.0.cmp(&b.0));
            candidates.truncate(limit);
        }
        candidates.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let mut response = ListReplicasPageResponse::default();
        let mut bytes = 0;
        for (_, replica) in candidates {
            let replica = replica.into();
            bytes += encoding::message::encoded_len(1, &replica);
            if bytes > MAX_PAGE_BYTES {
                break;
            }
            response.replicas.push(replica);
        }
        if response.replicas.len() == remaining {
            return Ok(response);
        }

        // Make room for the token, always resuming after the last entry sent.
        while let Some(last) = response.replicas.last() {
            let key = (last.pooltype, last.pooluuid.clone(), last.uuid.clone());
            response.next_page_token = serde_json::to_vec(&(&key, self.tag(&key)))
                .map_err(|e| Status::internal(e.to_string()))?;
            if response.encoded_len() <= MAX_PAGE_BYTES {
                return Ok(response);
            }
            response.replicas.pop();
        }
        Err(Status::resource_exhausted(
            "A single replica exceeds the page size limit",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    fn candidate(pool: &str, uuid: &str) -> (Key, Replica) {
        let replica = Replica {
            pooluuid: pool.into(),
            uuid: uuid.into(),
            ..Default::default()
        };
        ((0, pool.into(), uuid.into()), replica)
    }

    #[test]
    fn resume_after_deleted_replica_with_same_id_in_another_pool() {
        let tokens = RandomState::new();
        let options = ListReplicaOptions::default();
        let mut pagination = Pagination {
            page_size: 1,
            ..Default::default()
        };
        let first = Page::new(&tokens, &options, pagination.clone())
            .unwrap()
            .build(vec![candidate("b", "1"), candidate("a", "1")])
            .unwrap();
        assert_eq!(first.replicas, [candidate("a", "1").1]);
        assert!(!first.next_page_token.is_empty());

        pagination.page_token = first.next_page_token;
        pagination.page_size = u64::MAX;
        let page = Page::new(&tokens, &options, pagination).unwrap();
        // A new entry before the cursor must not move the next page.
        let mut entries = vec![candidate("a", "0"), candidate("b", "1")];
        entries.retain(|(key, _)| page.includes(key));
        let last = page.build(entries).unwrap();
        assert_eq!(last.replicas, [candidate("b", "1").1]);
        assert!(last.next_page_token.is_empty());
    }

    #[test]
    fn reject_malformed_or_out_of_scope_tokens() {
        let tokens = RandomState::new();
        let options = ListReplicaOptions::default();
        let mut pagination = Pagination {
            page_size: 1,
            ..Default::default()
        };
        pagination.page_token = Page::new(&tokens, &options, pagination.clone())
            .unwrap()
            .build(vec![candidate("a", "1"), candidate("a", "2")])
            .unwrap()
            .next_page_token;
        let changed = ListReplicaOptions {
            poolname: Some("other".into()),
            ..Default::default()
        };
        for result in [
            Page::new(&tokens, &changed, pagination.clone()),
            Page::new(&RandomState::new(), &options, pagination.clone()),
            Page::new(
                &tokens,
                &options,
                Pagination {
                    page_token: vec![0xff],
                    ..Default::default()
                },
            ),
        ] {
            assert_eq!(result.err().unwrap().code(), Code::InvalidArgument);
        }
    }

    #[test]
    fn byte_limit_includes_token_and_never_returns_an_empty_continuation() {
        let page =
            || Page::new(&RandomState::new(), &Default::default(), Default::default()).unwrap();
        let small = candidate("a", "1");
        let mut large = candidate("a", "2");
        // The two entries together fill exactly one response without a token.
        large.1.name = "x".repeat(MAX_PAGE_BYTES - 24);
        let full = page().build(vec![small.clone(), large.clone()]).unwrap();
        assert_eq!(full.encode_to_vec().len(), MAX_PAGE_BYTES);
        assert!(full.next_page_token.is_empty());

        let entries = vec![small, large.clone(), candidate("a", "3")];
        let response = page().build(entries).unwrap();
        assert!(response.encode_to_vec().len() <= MAX_PAGE_BYTES);
        assert_eq!(response.replicas, [candidate("a", "1").1]);
        assert!(!response.next_page_token.is_empty());

        large.1.name = "x".repeat(MAX_PAGE_BYTES);
        assert_eq!(
            page().build(vec![large]).unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
}
