package session

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	maxEvidenceBytes = 32 << 20
	maxEvidenceLine  = 1 << 20
	maxEvidenceRows  = 100_000
	maxEvidenceNodes = 50_000
	maxEvidenceWork  = 1_000_000
)

// EvidenceProvenance is trusted host metadata attached only to original message records.
type EvidenceProvenance struct {
	OwnerID       string `json:"owner_id"`
	IncarnationID string `json:"incarnation_id"`
	Source        string `json:"source"`
	Eligible      bool   `json:"eligible"`
}

type EvidenceRequest struct {
	OwnerID           string
	SessionID         string
	IncarnationID     string
	AfterHeadOffset   int64 // Advisory only; it never excludes reactivated originals with earlier first-publish offsets.
	ThroughHeadOffset int64
	Limit             int
}

type EvidenceRef struct {
	OwnerID       string    `json:"owner_id"`
	SessionID     string    `json:"session_id"`
	IncarnationID string    `json:"incarnation_id"`
	MessageID     string    `json:"message_id"`
	HeadOffset    int64     `json:"head_offset"`
	Source        string    `json:"source"`
	PublishedAt   time.Time `json:"published_at"`
}

type EvidenceMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type EvidenceOriginal struct {
	Ref     EvidenceRef     `json:"ref"`
	Message EvidenceMessage `json:"message"`
	Lineage []string        `json:"lineage,omitempty"`
}

type EvidenceSnapshot struct {
	LatestHeadOffset   int64              `json:"latest_head_offset"`
	CapturedHeadOffset int64              `json:"captured_head_offset"`
	Originals          []EvidenceOriginal `json:"originals"`
}

type EvidenceReader struct {
	repo *Repository
}

func NewEvidenceReader(repo *Repository) *EvidenceReader {
	return &EvidenceReader{repo: repo}
}

func (r *EvidenceReader) Read(ctx context.Context, req EvidenceRequest) (EvidenceSnapshot, error) {
	var empty EvidenceSnapshot
	if ctx == nil {
		return empty, errors.New("session: nil evidence context")
	}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if r == nil || r.repo == nil || !validSessionID(req.SessionID) || req.OwnerID == "" || req.IncarnationID == "" || req.Limit <= 0 || req.AfterHeadOffset < 0 || req.ThroughHeadOffset < 0 {
		return empty, errors.New("session: invalid evidence request")
	}

	store, cached := r.repo.Peek(req.SessionID)
	storeLocked := false
	if cached {
		if !store.mu.TryLock() {
			return empty, fmt.Errorf("session: cached evidence store is busy: %w", ErrStoreLocked)
		}
		storeLocked = true
	}

	dir := filepath.Join(r.repo.root, req.SessionID)
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: evidence source %s: %w", req.SessionID, ErrSessionNotFound)
	}
	if err != nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: inspect evidence source: %w", err)
	}
	if !info.IsDir() {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source is not a directory")
	}
	if cached && store.dir != dir {
		store.mu.Unlock()
		return empty, errors.New("session: evidence store directory mismatch")
	}

	var storeFence *evidenceStoreFence
	if !cached || store.file == nil {
		storeFence, err = acquireEvidenceStoreFence(dir)
		if err != nil {
			if storeLocked {
				store.mu.Unlock()
			}
			return empty, err
		}
		defer storeFence.Close()
	} else if store.lock == nil {
		store.mu.Unlock()
		return empty, fmt.Errorf("session: cached evidence store has no directory lock: %w", ErrStoreLocked)
	}
	if err := evidencePoisoned(dir); err != nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, err
	}
	incarnation, err := readEvidenceIncarnation(dir)
	if err != nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, err
	}
	if incarnation != req.IncarnationID {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence request incarnation does not match source")
	}

	path := filepath.Join(dir, newDataFileName(dir))
	if cached && store.path != path {
		store.mu.Unlock()
		return empty, errors.New("session: evidence store data path mismatch")
	}
	legacyPath := filepath.Join(dir, legacyDataFileName)
	if _, err := os.Lstat(legacyPath); err == nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source uses non-canonical legacy layout")
	} else if !errors.Is(err, os.ErrNotExist) {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: inspect legacy evidence path: %w", err)
	}
	f, err := openEvidenceFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: evidence source %s: %w", req.SessionID, ErrSessionNotFound)
	}
	if err != nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: open evidence source: %w", err)
	}
	defer f.Close()
	startInfo, err := f.Stat()
	if err != nil || !startInfo.Mode().IsRegular() {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source is not a regular file")
	}
	pathInfo, err := os.Lstat(path)
	if err != nil || !pathInfo.Mode().IsRegular() || !os.SameFile(startInfo, pathInfo) {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source changed during open")
	}
	if storeLocked && store.file != nil {
		if storeInfo, err := store.file.Stat(); err != nil || !os.SameFile(startInfo, storeInfo) {
			store.mu.Unlock()
			return empty, errors.New("session: evidence source differs from cached store inode")
		}
		lockInfo, err := store.lock.Stat()
		lockPathInfo, pathErr := os.Lstat(filepath.Join(dir, "lock"))
		if err != nil || pathErr != nil || !lockPathInfo.Mode().IsRegular() || !os.SameFile(lockInfo, lockPathInfo) {
			store.mu.Unlock()
			return empty, errors.New("session: cached evidence store lock detached")
		}
	}
	if storeFence != nil {
		if err := storeFence.Verify(dir); err != nil {
			if storeLocked {
				store.mu.Unlock()
			}
			return empty, err
		}
	}
	captureSize := startInfo.Size()
	if captureSize < 0 || captureSize > maxEvidenceBytes {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source exceeds scan budget")
	}
	captured := make([]byte, int(captureSize))
	if err := readEvidenceCapture(ctx, f, captured); err != nil {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, fmt.Errorf("session: capture evidence source: %w", err)
	}
	endInfo, err := f.Stat()
	if err != nil || !os.SameFile(startInfo, endInfo) || endInfo.Size() != captureSize {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source changed during capture")
	}
	pathInfo, err = os.Lstat(path)
	if err != nil || !os.SameFile(startInfo, pathInfo) {
		if storeLocked {
			store.mu.Unlock()
		}
		return empty, errors.New("session: evidence source detached during capture")
	}
	if storeLocked && store.file != nil {
		lockInfo, err := store.lock.Stat()
		lockPathInfo, pathErr := os.Lstat(filepath.Join(dir, "lock"))
		if err != nil || pathErr != nil || !lockPathInfo.Mode().IsRegular() || !os.SameFile(lockInfo, lockPathInfo) {
			store.mu.Unlock()
			return empty, errors.New("session: cached evidence store lock detached during capture")
		}
	}
	if storeFence != nil {
		if err := storeFence.Verify(dir); err != nil {
			if storeLocked {
				store.mu.Unlock()
			}
			return empty, err
		}
		if err := storeFence.Close(); err != nil {
			if storeLocked {
				store.mu.Unlock()
			}
			return empty, err
		}
		storeFence = nil
	}
	if storeLocked {
		store.mu.Unlock()
	}

	return scanEvidence(ctx, bufio.NewReader(bytes.NewReader(captured)), req, captureSize)
}

func readEvidenceCapture(ctx context.Context, file *os.File, dst []byte) error {
	const chunkSize = 64 << 10
	for offset := 0; offset < len(dst); {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := offset + chunkSize
		if end > len(dst) {
			end = len(dst)
		}
		n, err := file.ReadAt(dst[offset:end], int64(offset))
		offset += n
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return ctx.Err()
}

func readEvidenceLine(ctx context.Context, reader *bufio.Reader) ([]byte, error) {
	line := make([]byte, 0, 4096)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		part, err := reader.ReadSlice('\n')
		if len(line)+len(part) > maxEvidenceLine {
			return nil, errors.New("session: evidence line budget exceeded")
		}
		line = append(line, part...)
		if err == nil {
			return line, nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}

func scanEvidence(ctx context.Context, reader *bufio.Reader, req EvidenceRequest, size int64) (EvidenceSnapshot, error) {
	var out EvidenceSnapshot
	var records []evidenceRecord
	var offset int64
	for rows := 0; offset < size; rows++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if rows >= maxEvidenceRows {
			return out, errors.New("session: evidence row budget exceeded")
		}
		line, err := readEvidenceLine(ctx, reader)
		if err != nil {
			return out, fmt.Errorf("session: evidence contains incomplete or unreadable line: %w", err)
		}
		if offset+int64(len(line)) > size {
			return out, errors.New("session: evidence line exceeds captured prefix")
		}
		offset += int64(len(line))
		var rec Record
		if err := json.Unmarshal(line[:len(line)-1], &rec); err != nil {
			return out, fmt.Errorf("session: malformed evidence record at offset %d: %w", offset, err)
		}
		records = append(records, evidenceRecord{rec: rec, end: offset})
		if len(records) > maxEvidenceNodes {
			return out, errors.New("session: evidence work budget exceeded")
		}
	}
	if offset != size {
		return out, errors.New("session: evidence snapshot ended at a partial record")
	}
	return buildEvidenceSnapshot(ctx, records, req)
}

type evidenceRecord struct {
	rec Record
	end int64
}

type evidenceNode struct {
	rec             Record
	id              string
	parent          *evidenceNode
	cloneOf         *evidenceNode
	lineageInvalid  bool
	coverage        []*evidenceNode
	coverageInvalid bool
}

func buildEvidenceSnapshot(ctx context.Context, records []evidenceRecord, req EvidenceRequest) (EvidenceSnapshot, error) {
	var out EvidenceSnapshot
	if len(records) == 0 || records[0].rec.Kind != kindMetadata || records[0].rec.Meta == nil || records[0].rec.Meta.SessionID != req.SessionID {
		return out, fmt.Errorf("session: evidence metadata session mismatch: %w", ErrSessionNotFound)
	}
	work := 0
	spend := func() error {
		work++
		if work > maxEvidenceWork {
			return errors.New("session: evidence replay work budget exceeded")
		}
		return ctx.Err()
	}
	byID := make(map[string]*evidenceNode)
	allNodes := make([]*evidenceNode, 0, len(records))
	firstPublish := make(map[*evidenceNode]int64)
	firstPublishAt := make(map[*evidenceNode]time.Time)
	latestHead := int64(0)
	var active []*evidenceNode
	var selected []*evidenceNode
	var selectedOffset int64
	for i, item := range records {
		if err := spend(); err != nil {
			return out, err
		}
		rec := item.rec
		if i > 0 && rec.Kind == kindMetadata {
			return out, errors.New("session: duplicate evidence session metadata")
		}
		if rec.Kind == kindMsg || rec.Kind == kindCompact {
			id := rec.NodeID()
			if id == "" {
				return out, errors.New("session: evidence node has empty ID")
			}
			node := &evidenceNode{rec: rec, id: id}
			if parent := rec.ParentID(); parent != "" {
				node.parent = byID[parent]
				if node.parent == nil {
					node.lineageInvalid = true
				}
			}
			if rec.Kind == kindMsg && rec.Msg != nil && rec.Msg.CloneOf != "" {
				node.cloneOf = byID[rec.Msg.CloneOf]
				if node.cloneOf == nil || node.cloneOf.rec.Kind != kindMsg || node.cloneOf.rec.Msg == nil {
					node.lineageInvalid = true
				}
			}
			if rec.Kind == kindCompact && rec.Comp != nil {
				from, to := -1, -1
				for n, candidate := range active {
					if err := spend(); err != nil {
						return out, err
					}
					if candidate.id == rec.Comp.CoveredFrom {
						from = n
					}
					if candidate.id == rec.Comp.CoveredTo {
						to = n
					}
				}
				if from < 0 || to < from {
					node.coverageInvalid = true
				} else {
					expectedParent := ""
					if from > 0 {
						expectedParent = active[from-1].id
					}
					if rec.Comp.Parent != expectedParent {
						node.coverageInvalid = true
					}
					node.coverage = append([]*evidenceNode(nil), active[from:to+1]...)
				}
			}
			byID[id] = node
			allNodes = append(allNodes, node)
			continue
		}
		if rec.Kind != kindHead || rec.Head == nil {
			continue
		}
		latestHead = item.end
		tail := rec.Head.Tail
		var head *evidenceNode
		if tail != "" {
			head = byID[tail]
			if head == nil {
				return out, errors.New("session: head references unresolved node")
			}
		}
		path, err := evidenceNodePath(head, spend)
		if err != nil {
			return out, err
		}
		active = path
		for _, node := range active {
			if err := spend(); err != nil {
				return out, err
			}
			if node.lineageInvalid {
				return out, errors.New("session: published node has invalid lineage")
			}
			if node.coverageInvalid {
				return out, errors.New("session: published compact has invalid coverage")
			}
		}
		if previous := i - 1; previous >= 0 && records[previous].rec.Kind == kindMsg {
			msg := records[previous].rec
			if msg.Msg != nil && msg.Evidence != nil && msg.Msg.CloneOf == "" && msg.Msg.ID == tail {
				node := byID[msg.Msg.ID]
				if node != nil && firstPublish[node] == 0 {
					firstPublish[node] = item.end
					firstPublishAt[node] = rec.Head.CreatedAt
				}
			}
		}
		if req.ThroughHeadOffset == 0 || item.end <= req.ThroughHeadOffset {
			selected = active
			selectedOffset = item.end
		}
	}
	if req.ThroughHeadOffset > 0 && selectedOffset != req.ThroughHeadOffset {
		return out, errors.New("session: requested evidence head offset is not an exact published head")
	}
	out.LatestHeadOffset = latestHead
	if req.ThroughHeadOffset == 0 {
		selectedOffset = latestHead
	}
	out.CapturedHeadOffset = selectedOffset
	if selectedOffset == 0 {
		return out, nil
	}
	eligible := make(map[*evidenceNode][]string)
	seen := make(map[*evidenceNode]bool)
	var visit func(*evidenceNode, string) error
	visit = func(node *evidenceNode, via string) error {
		if node == nil || seen[node] {
			return nil
		}
		if err := spend(); err != nil {
			return err
		}
		seen[node] = true
		if node.rec.Kind == kindMsg && node.rec.Msg != nil {
			if node.rec.Msg.CloneOf != "" {
				original, clones, err := evidenceOriginalNode(node, spend)
				if err != nil {
					return err
				}
				eligible[original] = append(eligible[original], clones...)
			} else if node.rec.Evidence != nil && node.rec.Evidence.Eligible {
				eligible[node] = append(eligible[node], via)
			}
		}
		for _, covered := range node.coverage {
			if err := visit(covered, "compact:"+node.id); err != nil {
				return err
			}
		}
		return visit(node.parent, via)
	}
	for i := len(selected) - 1; i >= 0; i-- {
		if err := visit(selected[i], ""); err != nil {
			return out, err
		}
	}
	for _, node := range allNodes {
		if err := spend(); err != nil {
			return out, err
		}
		lineage, ok := eligible[node]
		if !ok || node.rec.Msg == nil || node.rec.Evidence == nil || !node.rec.Evidence.Eligible || firstPublish[node] == 0 {
			continue
		}
		prov := node.rec.Evidence
		if prov.OwnerID != req.OwnerID {
			return EvidenceSnapshot{}, errors.New("session: evidence owner mismatch")
		}
		if prov.IncarnationID != req.IncarnationID {
			continue
		}
		if prov.Source == "" {
			return EvidenceSnapshot{}, errors.New("session: eligible evidence has no source")
		}
		out.Originals = append(out.Originals, EvidenceOriginal{
			Ref: EvidenceRef{OwnerID: prov.OwnerID, SessionID: req.SessionID, IncarnationID: prov.IncarnationID,
				MessageID: node.rec.Msg.ID, HeadOffset: firstPublish[node], Source: prov.Source, PublishedAt: firstPublishAt[node]},
			Message: EvidenceMessage{Role: node.rec.Msg.Role, Content: node.rec.Msg.Content},
			Lineage: uniqueStrings(lineage),
		})
		if len(out.Originals) == req.Limit {
			break
		}
	}
	return out, nil
}

func evidenceOriginalNode(node *evidenceNode, spend func() error) (*evidenceNode, []string, error) {
	var clones []string
	for node != nil && node.rec.Msg != nil && node.rec.Msg.CloneOf != "" {
		if err := spend(); err != nil {
			return nil, nil, err
		}
		clones = append(clones, node.id)
		node = node.cloneOf
	}
	if node == nil || node.rec.Kind != kindMsg || node.rec.Msg == nil {
		return nil, nil, errors.New("session: evidence clone has no original ancestor")
	}
	return node, clones, nil
}

func evidenceNodePath(head *evidenceNode, spend func() error) ([]*evidenceNode, error) {
	var reverse []*evidenceNode
	seen := make(map[*evidenceNode]bool)
	for node := head; node != nil; node = node.parent {
		if err := spend(); err != nil {
			return nil, err
		}
		if seen[node] {
			return nil, errors.New("session: evidence ancestry cycle")
		}
		seen[node] = true
		reverse = append(reverse, node)
	}
	path := make([]*evidenceNode, len(reverse))
	for i := range reverse {
		path[len(reverse)-1-i] = reverse[i]
	}
	return path, nil
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value != "" && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	return out
}

type evidenceStoreFence struct {
	file *os.File
	path string
	info os.FileInfo
}

func acquireEvidenceStoreFence(dir string) (*evidenceStoreFence, error) {
	path := filepath.Join(dir, "lock")
	file, err := openEvidenceFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("session: evidence store lock is missing: %w", ErrStoreLocked)
	}
	if err != nil {
		return nil, fmt.Errorf("session: open evidence store lock: %w", err)
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, errors.New("session: evidence store lock is not a regular file")
	}
	if err := lockEvidenceStore(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	fence := &evidenceStoreFence{file: file, path: path, info: info}
	if err := fence.Verify(dir); err != nil {
		_ = fence.Close()
		return nil, err
	}
	return fence, nil
}

func (f *evidenceStoreFence) Verify(dir string) error {
	if f == nil || f.file == nil || f.path != filepath.Join(dir, "lock") {
		return errors.New("session: invalid evidence store fence")
	}
	current, err := os.Lstat(f.path)
	if err != nil || !current.Mode().IsRegular() || !os.SameFile(f.info, current) {
		return errors.New("session: evidence store lock changed during capture")
	}
	opened, err := f.file.Stat()
	if err != nil || !os.SameFile(f.info, opened) {
		return errors.New("session: evidence store lock descriptor changed")
	}
	return nil
}

func (f *evidenceStoreFence) Close() error {
	if f == nil || f.file == nil {
		return nil
	}
	file := f.file
	f.file = nil
	return errors.Join(unlockEvidenceStore(file), file.Close())
}

func evidencePoisoned(dir string) error {
	path := filepath.Join(dir, securityPoisonMarker)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("session: inspect security poison marker: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("session: invalid security poison marker")
	}
	return ErrStorePoisoned
}
