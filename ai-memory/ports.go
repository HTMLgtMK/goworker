package memory

import "context"

type Searcher interface {
	Search(context.Context, SearchQuery) ([]Item, error)
}

type ReadStore interface {
	Search(context.Context, SearchQuery) ([]Item, error)
	Get(context.Context, ItemID) (Item, error)
}

type ManualStore interface {
	Remember(context.Context, ManualInput) (Item, error)
	Update(context.Context, UpdateInput) (Item, error)
	Archive(context.Context, ItemID, Revision) (Item, error)
	Forget(context.Context, ItemID, Revision) error
}

type ServiceStore interface {
	ReadStore
	ManualStore
	OwnerID() OwnerID
	Close() error
}

type ReaderCapability interface {
	Search(context.Context, Actor, SearchQuery) ([]Item, error)
}

type RunReaderCapability interface {
	SearchRun(context.Context, Actor, RunGrant, SearchQuery) ([]RunSearchResult, error)
}

type ManagementCapability interface {
	Get(context.Context, Actor, ItemID) (Item, error)
	List(context.Context, Actor, SearchQuery) ([]Item, error)
	Remember(context.Context, Actor, ManualInput) (Item, error)
	Update(context.Context, Actor, UpdateInput) (Item, error)
	Archive(context.Context, Actor, ItemID, Revision) (Item, error)
	Forget(context.Context, Actor, ItemID, Revision) error
	ListConflicts(context.Context, Actor, ConflictQuery) ([]Conflict, error)
	GetConflict(context.Context, Actor, string) (Conflict, error)
	ResolveConflict(context.Context, Actor, ResolveConflictInput) (Conflict, error)
	ListJobs(context.Context, Actor, JobQuery) ([]Job, error)
	GetJob(context.Context, Actor, string) (Job, error)
	RetryJob(context.Context, Actor, string) (Job, error)
	Stats(context.Context, Actor) (Stats, error)
	RequestJob(context.Context, Actor, JobTriggerInput) (Job, error)
}

type RevisionCapability interface {
	ListRevisions(context.Context, Actor, ItemID, RevisionQuery) (RevisionPage, error)
}

type RevisionStore interface {
	ListRevisions(context.Context, ItemID, Revision, int) ([]Item, error)
}

type ConflictStore interface {
	ListConflicts(context.Context, ConflictQuery) ([]Conflict, error)
	GetConflict(context.Context, string) (Conflict, error)
	ResolveConflict(context.Context, ResolveConflictInput) (Conflict, error)
}

type JobStore interface {
	ListJobs(context.Context, JobQuery) ([]Job, error)
	GetJob(context.Context, string) (Job, error)
	RetryJob(context.Context, string) (Job, error)
	Stats(context.Context) (Stats, error)
}

type JobRequester interface {
	RequestMemoryJob(context.Context, JobTriggerInput) (Job, error)
	RetryMemoryJob(context.Context, string) (Job, error)
}

type EvidenceNotifier interface {
	NotifyCommitted(context.Context, EvidenceSignal) error
}
