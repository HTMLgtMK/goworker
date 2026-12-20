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
}

type EvidenceNotifier interface {
	NotifyCommitted(context.Context, EvidenceSignal) error
}
