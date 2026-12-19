package memory

// Service is retained by the composition root. Runtime adapters should receive only
// ReaderCapability and EvidenceNotifier; management is wired separately by the host.
type Service interface {
	ReaderCapability
	ManagementCapability
	EvidenceNotifier
}
