use io_engine_api::v1::replica::{ListReplicasResponse, Replica};
use prost::encoding;
use tonic::Status;

const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn batches(
    replicas: Vec<Replica>,
) -> impl Iterator<Item = Result<ListReplicasResponse, Status>> {
    let mut replicas = replicas.into_iter().peekable();
    std::iter::from_fn(move || {
        let first = replicas.next()?;
        // Include the field tag and length prefix of each repeated replica.
        let mut bytes = encoding::message::encoded_len(1, &first);
        if bytes > MAX_BATCH_BYTES {
            return Some(Err(Status::resource_exhausted(
                "A single replica exceeds the batch size limit",
            )));
        }
        let mut batch = vec![first];
        while let Some(replica) = replicas.next_if(|r| {
            bytes += encoding::message::encoded_len(1, r);
            bytes <= MAX_BATCH_BYTES
        }) {
            batch.push(replica);
        }
        Some(Ok(ListReplicasResponse { replicas: batch }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn split_at_encoded_size_limit() {
        let mut large = Replica {
            name: "x".repeat(MAX_BATCH_BYTES),
            ..Default::default()
        };
        let overhead = encoding::message::encoded_len(1, &large) - MAX_BATCH_BYTES;
        large.name.truncate(MAX_BATCH_BYTES - overhead);
        let small = Replica::default();
        let mut batches = batches(vec![large, small.clone(), small.clone()]);
        let first = batches.next().unwrap().unwrap();
        assert_eq!(first.encode_to_vec().len(), MAX_BATCH_BYTES);
        assert_eq!(first.replicas.len(), 1);
        let second = batches.next().unwrap().unwrap();
        assert_eq!(second.replicas, [small.clone(), small]);
        assert!(batches.next().is_none());
    }

    #[test]
    fn reject_oversized_replica() {
        let replica = Replica {
            name: "x".repeat(MAX_BATCH_BYTES),
            ..Default::default()
        };
        let err = batches(vec![replica]).next().unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    }
}
