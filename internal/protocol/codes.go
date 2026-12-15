package protocol

// Kodovi zajedničkog API-ja (PI §18.7), internih odgovora i CP2 §26.2.
// Pomoćna replika može da potvrdi i raniji pokušaj iste operacije (§17.2).
const (
	CodeOK                  = "OK"
	CodeBootstrapped        = "BOOTSTRAPPED"
	CodeAlreadyBootstrapped = "ALREADY_BOOTSTRAPPED"
	CodePrepared            = "PREPARED"
	CodeCommitted           = "COMMITTED"
	CodeAlreadyPrepared     = "ALREADY_PREPARED"
	CodeAlreadyCommitted    = "ALREADY_COMMITTED"
	CodeAlreadyApplied      = "ALREADY_APPLIED"

	CodeNotMetadataLeader         = "NOT_METADATA_LEADER"
	CodeInvalidRequest            = "INVALID_REQUEST"
	CodeValueTooLarge             = "VALUE_TOO_LARGE"
	CodeInvalidPartition          = "INVALID_PARTITION"
	CodeInvalidOperationID        = "INVALID_OPERATION_ID"
	CodeInvalidDigest             = "INVALID_DIGEST"
	CodeInvalidProtocolMessage    = "INVALID_PROTOCOL_MESSAGE"
	CodeNotFound                  = "NOT_FOUND"
	CodeNotPrimary                = "NOT_PRIMARY"
	CodeNotReplica                = "NOT_REPLICA"
	CodeStaleEpoch                = "STALE_EPOCH"
	CodeFutureEpoch               = "FUTURE_EPOCH"
	CodeMetadataRevisionMismatch  = "METADATA_REVISION_MISMATCH"
	CodeSequenceGap               = "SEQUENCE_GAP"
	CodeUnknownOldOperation       = "UNKNOWN_OLD_OPERATION"
	CodeMissingPrepare            = "MISSING_PREPARE"
	CodeOperationConflict         = "OPERATION_CONFLICT"
	CodeRoutingLoop               = "ROUTING_LOOP"
	CodeClusterConfigMismatch     = "CLUSTER_CONFIG_MISMATCH"
	CodeStorageIO                 = "STORAGE_IO"
	CodeReplicationStorageIO      = "REPLICATION_STORAGE_IO"
	CodeReplicationCorrupt        = "REPLICATION_CORRUPT"
	CodePartitionDataMismatch     = "PARTITION_DATA_MISMATCH"
	CodeUnassignedPartitionData   = "UNASSIGNED_PARTITION_DATA"
	CodeDuplicatePartitionKey     = "DUPLICATE_PARTITION_KEY"
	CodeInternalError             = "INTERNAL_ERROR"
	CodeNodeNotReady              = "NODE_NOT_READY"
	CodeMetadataUnavailable       = "METADATA_UNAVAILABLE"
	CodePartitionNotReady         = "PARTITION_NOT_READY"
	CodePartitionNotApplied       = "PARTITION_NOT_APPLIED"
	CodePartitionRecoveryRequired = "PARTITION_RECOVERY_REQUIRED"
	CodeNoQuorum                  = "NO_QUORUM"
	CodeReplicaRecovering         = "REPLICA_RECOVERING"
	CodePartitionUnavailable      = "PARTITION_UNAVAILABLE"
	CodeDeadlineExceeded          = "DEADLINE_EXCEEDED"
)

// HTTPStatus vraća 0 za nepoznat kod, da pogrešan odgovor ne postane uspešan.
func HTTPStatus(code string) int {
	switch code {
	case CodeOK, CodeBootstrapped, CodeAlreadyBootstrapped, CodePrepared, CodeCommitted, CodeAlreadyPrepared, CodeAlreadyCommitted, CodeAlreadyApplied:
		return 200
	case CodeNotMetadataLeader:
		return 307
	case CodeInvalidRequest, CodeInvalidPartition, CodeInvalidOperationID, CodeInvalidDigest,
		CodeInvalidProtocolMessage, CodeValueTooLarge:
		return 400
	case CodeNotFound:
		return 404
	case CodeNotPrimary, CodeNotReplica, CodeStaleEpoch, CodeFutureEpoch, CodeMetadataRevisionMismatch,
		CodeSequenceGap, CodeUnknownOldOperation, CodeMissingPrepare, CodeOperationConflict,
		CodeRoutingLoop, CodeClusterConfigMismatch:
		return 409
	case CodeStorageIO, CodeReplicationStorageIO, CodeReplicationCorrupt, CodePartitionDataMismatch,
		CodeUnassignedPartitionData, CodeDuplicatePartitionKey, CodeInternalError:
		return 500
	case CodeNodeNotReady, CodeMetadataUnavailable, CodePartitionNotReady, CodePartitionNotApplied,
		CodePartitionRecoveryRequired, CodeNoQuorum, CodeReplicaRecovering, CodePartitionUnavailable:
		return 503
	case CodeDeadlineExceeded:
		return 504
	default:
		return 0
	}
}

// PublicCode je preslikavanje na izlazu iz rutera. Interni trag zadržava
// izvorni kod. Nedostupna particija sama po sebi ne dokazuje gubitak kvoruma.
func PublicCode(code string) string {
	switch code {
	case CodeReplicationStorageIO, CodeReplicationCorrupt:
		return CodeStorageIO
	case CodePartitionRecoveryRequired:
		return CodeReplicaRecovering
	case CodePartitionNotReady, CodeNotReplica,
		CodeSequenceGap, CodeUnknownOldOperation, CodeMissingPrepare, CodeOperationConflict:
		return CodePartitionUnavailable
	case CodeNotMetadataLeader:
		return CodeMetadataUnavailable
	case CodeCommitted:
		return CodeOK
	case CodeBootstrapped, CodeAlreadyBootstrapped, CodePrepared, CodeAlreadyPrepared, CodeAlreadyCommitted, CodeAlreadyApplied:
		return CodeInternalError
	default:
		if HTTPStatus(code) == 0 {
			return CodeInternalError
		}
		return code
	}
}
