package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/sink"
)

// spoolFlushRows bounds how many rows are buffered by the streaming Parquet
// merger before it flushes a row group to disk. Keeping this small keeps the
// flush memory footprint O(row group), independent of the flush interval.
const spoolFlushRows = 4096

// StagingPathProvider is implemented by uploaders that stage Parquet files on
// the local filesystem. Spool-mode encoding writes directly to this path so no
// encoded object body is ever held in memory.
type StagingPathProvider interface {
	StagingPath(key string) string
}

// spoolEntry is one cursor/entity/event-date chunk stored as a small Parquet
// file on local disk. Entries remain on disk until a batch commits and the
// checkpoint advances.
type spoolEntry struct {
	cursor       int64
	eventUnixSec int64
	createdAt    time.Time
	path         string
	rows         int64
	estBytes     int64
	fileBytes    int64
}

func (e spoolEntry) eventTime() time.Time {
	if e.eventUnixSec > 0 {
		return time.Unix(e.eventUnixSec, 0).UTC()
	}
	if !e.createdAt.IsZero() {
		return e.createdAt.UTC()
	}
	return time.Now().UTC()
}

type spoolEntity struct {
	entries []spoolEntry
	rows    int64
	bytes   int64
	first   int64
	last    int64
	has     bool
}

type spoolStore struct {
	entities map[string]*spoolEntity
}

type spoolChunkFile struct {
	rows     int
	first    int64
	last     int64
	tempPath string
	size     int64
}

type spoolGroupFiles struct {
	entity    string
	eventTime time.Time
	chunks    []spoolChunkFile
}

func (s *Sink) spoolEnabled() bool { return s.spoolDir != "" }

func (s *Sink) hiveKey(entity string, first, last int64, eventTime time.Time) string {
	return HiveKeyFor(s.prefix, s.chainSlug, entity, first, last, eventTime, !s.omitChainPartition)
}

// resetSpool clears transient spool files on startup. Any uncommitted spool
// data is replayed from the last checkpoint; committed data was already
// uploaded and checkpointed.
func (s *Sink) resetSpool() error {
	if !s.spoolEnabled() {
		return nil
	}
	if err := os.RemoveAll(s.spoolDir); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(s.spoolDir, "in"), 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(s.spoolDir, "out"), 0o755); err != nil {
		return err
	}
	s.mu.Lock()
	if s.spool == nil {
		s.spool = &spoolStore{entities: map[string]*spoolEntity{}}
	} else {
		s.spool.entities = map[string]*spoolEntity{}
	}
	s.totalBuffered = 0
	s.bufferedBytes = 0
	s.mu.Unlock()
	return nil
}

func (s *Sink) ensureSpoolDirs() error {
	for _, d := range []string{filepath.Join(s.spoolDir, "in"), filepath.Join(s.spoolDir, "out")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	return nil
}

func sanitizeSpoolName(s string) string {
	if s == "" {
		return "unknown"
	}
	repl := strings.NewReplacer("/", "_", "\\", "_", "..", "_")
	return repl.Replace(s)
}

func (s *Sink) addSpoolEntryLocked(entity string, en spoolEntry) {
	if s.spool == nil {
		s.spool = &spoolStore{entities: map[string]*spoolEntity{}}
	}
	se := s.spool.entities[entity]
	if se == nil {
		se = &spoolEntity{}
		s.spool.entities[entity] = se
	}
	se.entries = append(se.entries, en)
	se.rows += en.rows
	se.bytes += en.estBytes
	if !se.has {
		se.first = en.cursor
		se.last = en.cursor
		se.has = true
	} else {
		if en.cursor < se.first {
			se.first = en.cursor
		}
		if en.cursor > se.last {
			se.last = en.cursor
		}
	}
	s.totalBuffered += int(en.rows)
	s.bufferedBytes += en.estBytes
}

func (s *Sink) recomputeSpoolEntity(se *spoolEntity) {
	se.rows = 0
	se.bytes = 0
	se.first = 0
	se.last = 0
	se.has = false
	for _, en := range se.entries {
		se.rows += en.rows
		se.bytes += en.estBytes
		if !se.has {
			se.first = en.cursor
			se.last = en.cursor
			se.has = true
		} else {
			if en.cursor < se.first {
				se.first = en.cursor
			}
			if en.cursor > se.last {
				se.last = en.cursor
			}
		}
	}
}

func (s *Sink) recalcSpoolTotalsLocked() {
	total := 0
	var bytes int64
	if s.spool != nil {
		for _, se := range s.spool.entities {
			total += int(se.rows)
			bytes += se.bytes
		}
	}
	s.totalBuffered = total
	s.bufferedBytes = bytes
}

// sendEntitySpool encodes each cursor/event-date slice of rows to a small
// Parquet file on local disk. The rows slice is short lived; only metadata is
// kept in memory.
func (s *Sink) sendEntitySpool(ctx context.Context, topic, entity string, layout *parquetLayout, rows []map[string]any) (sink.Waiter, error) {
	f := &pendingFuture{done: make(chan struct{})}
	if layout == nil {
		close(f.done)
		return f, fmt.Errorf("spool: unknown entity %q", entity)
	}
	now := time.Now()
	type bucketKey struct {
		cursor   int64
		eventSec int64
	}
	buckets := map[bucketKey]*entityBuffer{}
	order := make([]bucketKey, 0)
	for _, row := range rows {
		if row == nil {
			continue
		}
		cursor := cursorOf(row)
		eventSec := rowEventUnixSec(row)
		k := bucketKey{cursor: cursor, eventSec: eventSec}
		b := buckets[k]
		if b == nil {
			b = &entityBuffer{layout: layout, since: now}
			buckets[k] = b
			order = append(order, k)
		}
		b.appendCompactRow(layout, row, cursor, eventSec, estimateRowBytes(row), now)
	}
	if len(order) == 0 {
		close(f.done)
		return f, nil
	}

	if err := s.ensureSpoolDirs(); err != nil {
		return nil, err
	}
	dir := filepath.Join(s.spoolDir, "in", sanitizeSpoolName(entity))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries := make([]spoolEntry, 0, len(order))
	cleanup := func() {
		for _, en := range entries {
			_ = os.Remove(en.path)
		}
	}
	for _, k := range order {
		b := buckets[k]
		if b.count() == 0 {
			continue
		}
		indices := make([]int, b.count())
		for i := range indices {
			indices[i] = i
		}
		body, err := encodeCompactRows(layout, b, indices)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("spool encode %s: %w", entity, err)
		}
		tf, err := os.CreateTemp(dir, "c*.parquet")
		if err != nil {
			cleanup()
			return nil, err
		}
		path := tf.Name()
		if _, err := tf.Write(body); err != nil {
			tf.Close()
			_ = os.Remove(path)
			cleanup()
			return nil, err
		}
		if err := tf.Close(); err != nil {
			_ = os.Remove(path)
			cleanup()
			return nil, err
		}
		entries = append(entries, spoolEntry{
			cursor:       k.cursor,
			eventUnixSec: k.eventSec,
			createdAt:    now,
			path:         path,
			rows:         int64(b.count()),
			estBytes:     b.bytes,
			fileBytes:    int64(len(body)),
		})
	}

	s.mu.Lock()
	for _, en := range entries {
		s.addSpoolEntryLocked(entity, en)
	}
	shouldFlush := s.shouldFlushSpoolLocked()
	s.mu.Unlock()

	close(f.done)
	if shouldFlush {
		if err := s.FlushAll(ctx); err != nil && s.logger != nil {
			s.logger.Warn("storage.size_flush_failed", "error", err.Error())
		}
	}
	return f, nil
}

func (s *Sink) shouldFlushSpoolLocked() bool {
	if s.targetFileBytes > 0 && s.bufferedBytes >= s.targetFileBytes {
		return true
	}
	if s.maxBufferBytes > 0 && s.bufferedBytes >= s.maxBufferBytes {
		return true
	}
	if s.maxBufferRecords > 0 && s.totalBuffered >= s.maxBufferRecords {
		return true
	}
	if s.flushMaxRows > 0 && s.totalBuffered >= s.flushMaxRows {
		return true
	}
	if s.flushMaxBlock > 0 && s.spool != nil {
		for _, se := range s.spool.entities {
			if se.rows > 0 && se.last-se.first+1 >= s.flushMaxBlock {
				return true
			}
		}
	}
	return false
}

func (s *Sink) spoolSnapshotLocked() []EntityBufferSnapshot {
	if s.spool == nil {
		return nil
	}
	out := make([]EntityBufferSnapshot, 0, len(s.spool.entities))
	for name, se := range s.spool.entities {
		if se == nil || se.rows == 0 {
			continue
		}
		var firstPtr, lastPtr *int64
		if se.has {
			first := se.first
			last := se.last
			firstPtr = &first
			lastPtr = &last
		}
		out = append(out, EntityBufferSnapshot{
			Entity:         name,
			BufferedRows:   se.rows,
			EstimatedBytes: se.bytes,
			FirstCursor:    firstPtr,
			LastCursor:     lastPtr,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Entity < out[j].Entity })
	return out
}

// selectSpoolLocked detaches eligible spool entries for a flush. Entries above
// the target watermark stay on disk for a later batch.
func (s *Sink) selectSpoolLocked(only []string, hasTarget bool, target int64) (map[string][]spoolEntry, int64) {
	selected := map[string][]spoolEntry{}
	var selectedEst int64
	entities := append([]string(nil), only...)
	if len(entities) == 0 && s.spool != nil {
		for e := range s.spool.entities {
			entities = append(entities, e)
		}
	}
	sort.Strings(entities)
	for _, e := range entities {
		se := s.spool.entities[e]
		if se == nil || se.rows == 0 {
			continue
		}
		var take, keep []spoolEntry
		if !hasTarget || len(only) > 0 {
			take = se.entries
		} else {
			for _, en := range se.entries {
				if en.cursor <= target {
					take = append(take, en)
				} else {
					keep = append(keep, en)
				}
			}
		}
		if len(take) > 0 {
			selected[e] = take
			for _, en := range take {
				selectedEst += en.estBytes
			}
		}
		if len(keep) > 0 {
			se.entries = keep
			s.recomputeSpoolEntity(se)
		} else {
			delete(s.spool.entities, e)
		}
	}
	s.recalcSpoolTotalsLocked()
	return selected, selectedEst
}

func (s *Sink) restoreSpoolLocked(selected map[string][]spoolEntry) {
	if s.spool == nil {
		s.spool = &spoolStore{entities: map[string]*spoolEntity{}}
	}
	for entity, entries := range selected {
		se := s.spool.entities[entity]
		if se == nil {
			se = &spoolEntity{}
			s.spool.entities[entity] = se
		}
		se.entries = append(se.entries, entries...)
		s.recomputeSpoolEntity(se)
	}
	s.recalcSpoolTotalsLocked()
}

func deleteSpoolFiles(paths []string) {
	for _, p := range paths {
		if p != "" {
			_ = os.Remove(p)
		}
	}
}

func (s *Sink) flushCommitSpoolLocked(ctx context.Context, opts flushOptions) error {
	dlog("flushall-enter-spool", "only", opts.only)
	if s.pending != nil {
		if err := s.finishBatchLocked(ctx, s.pending); err != nil {
			return err
		}
		deleteSpoolFiles(s.pendingSpoolFiles)
		s.pendingSpoolFiles = nil
		s.pending = nil
		s.setInflightBytes(0)
	}
	if s.pending == nil && s.journalPath != "" {
		if _, err := os.Stat(s.journalPath); err == nil {
			if err := s.recoverJournal(ctx); err != nil {
				return err
			}
		}
	}

	hasTarget := false
	var target int64
	if opts.target != nil {
		hasTarget = true
		target = *opts.target
	} else if len(opts.only) == 0 && s.watermark != nil {
		if wm := s.watermark(); wm != nil {
			hasTarget = true
			target = *wm
		}
	}
	saveCP := hasTarget && len(opts.only) == 0
	if opts.forceCheckpoint {
		saveCP = true
	}

	s.mu.Lock()
	selected, selectedEst := s.selectSpoolLocked(opts.only, hasTarget, target)
	if len(selected) > 0 {
		s.inflightBytes = selectedEst
	}
	s.mu.Unlock()

	if len(selected) == 0 {
		if saveCP && hasTarget {
			return s.saveCheckpoint(target)
		}
		return nil
	}

	au, isAtomic := s.uploader.(AtomicUploader)
	provider, hasProvider := s.uploader.(StagingPathProvider)
	if !isAtomic || !hasProvider {
		s.mu.Lock()
		s.restoreSpoolLocked(selected)
		s.mu.Unlock()
		s.setInflightBytes(0)
		return fmt.Errorf("spool mode requires an atomic uploader with local staging paths")
	}

	entities := make([]string, 0, len(selected))
	for e := range selected {
		entities = append(entities, e)
	}
	sort.Strings(entities)

	failRestore := func() {
		s.mu.Lock()
		s.restoreSpoolLocked(selected)
		s.mu.Unlock()
		s.setInflightBytes(0)
	}

	if err := s.ensureSpoolDirs(); err != nil {
		failRestore()
		return err
	}

	// Phase A: stream-merge each (entity, event_date) group into local
	// Parquet temp files. Memory stays bounded by spoolFlushRows.
	var groups []spoolGroupFiles
	var tempFiles []string
	cleanupTemps := func() {
		deleteSpoolFiles(tempFiles)
	}
	cleanupStaged := func(batch *flushBatch) {
		for i := range batch.objects {
			obj := &batch.objects[i]
			if !obj.Committed && obj.TempKey != "" {
				_ = au.Abort(ctx, obj.TempKey)
			}
		}
	}
	for _, entity := range entities {
		entries := selected[entity]
		if len(entries) == 0 {
			continue
		}
		layout, err := parquetLayoutFor(entity)
		if err != nil {
			cleanupTemps()
			failRestore()
			return err
		}
		byDate := map[string][]spoolEntry{}
		var dates []string
		for _, en := range entries {
			d := en.eventTime().Format("2006-01-02")
			if _, ok := byDate[d]; !ok {
				dates = append(dates, d)
			}
			byDate[d] = append(byDate[d], en)
		}
		sort.Strings(dates)
		for _, d := range dates {
			grp := byDate[d]
			sort.SliceStable(grp, func(i, j int) bool { return grp[i].cursor < grp[j].cursor })
			chunks, err := encodeSpoolGroupToTempFiles(s.spoolDir, layout, grp, s.targetFileBytes, s.maxFileBytes)
			if err != nil {
				cleanupTemps()
				failRestore()
				return err
			}
			eventTime := grp[0].eventTime()
			for _, ch := range chunks {
				tempFiles = append(tempFiles, ch.tempPath)
			}
			groups = append(groups, spoolGroupFiles{entity: entity, eventTime: eventTime, chunks: chunks})
		}
	}

	// Phase B: move finished temp files to the uploader's local staging path
	// and build the journal metadata (no object bodies in memory).
	batchID := newBatchID()
	batch := &flushBatch{journal: batchJournal{
		BatchID: batchID, TargetCursor: -1, CreatedAtMs: time.Now().UnixMilli(),
	}}
	if saveCP && hasTarget {
		batch.journal.TargetCursor = target
	}
	moved := map[string]bool{}
	for _, g := range groups {
		for i, ch := range g.chunks {
			key := s.hiveKey(g.entity, ch.first, ch.last, g.eventTime)
			if len(g.chunks) > 1 {
				key = strings.TrimSuffix(key, ".parquet") + fmt.Sprintf("-p%03d.parquet", i)
			}
			tempKey := stagingKey(s.prefix, batchID, key)
			dest := provider.StagingPath(tempKey)
			sum, err := sha256File(ch.tempPath)
			if err != nil {
				cleanupTemps()
				cleanupStaged(batch)
				failRestore()
				return err
			}
			if err := moveFileShared(ch.tempPath, dest); err != nil {
				cleanupTemps()
				cleanupStaged(batch)
				failRestore()
				return err
			}
			moved[ch.tempPath] = true
			batch.objects = append(batch.objects, batchObject{
				journalObject: journalObject{
					Entity: g.entity, TempKey: tempKey, FinalKey: key,
					Rows: ch.rows, First: ch.first, Last: ch.last, SHA256: sum,
				},
				bodyLen: int(ch.size),
			})
		}
	}
	for _, p := range tempFiles {
		if !moved[p] {
			_ = os.Remove(p)
		}
	}

	if err := writeJournal(s.journalPath, batch.toJournal()); err != nil {
		if s.logger != nil {
			s.logger.Warn("storage.journal_write_failed", "error", err.Error())
		}
		cleanupStaged(batch)
		failRestore()
		return err
	}
	var totalBodyBytes int64
	for i := range batch.objects {
		totalBodyBytes += int64(batch.objects[i].bodyLen)
	}
	if totalBodyBytes > selectedEst {
		s.setInflightBytes(totalBodyBytes)
	}
	if err := s.finishBatchLocked(ctx, batch); err != nil {
		s.pending = batch
		var files []string
		for _, entries := range selected {
			for _, en := range entries {
				files = append(files, en.path)
			}
		}
		s.pendingSpoolFiles = files
		return err
	}
	var donePaths []string
	for _, entries := range selected {
		for _, en := range entries {
			donePaths = append(donePaths, en.path)
		}
	}
	deleteSpoolFiles(donePaths)
	s.setInflightBytes(0)
	return nil
}

func encodeSpoolGroupToTempFiles(spoolDir string, layout *parquetLayout, entries []spoolEntry, targetBytes, maxBytes int64) ([]spoolChunkFile, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	if maxBytes <= 0 || len(entries) == 1 {
		return encodeSpoolRangeToTempFiles(spoolDir, layout, entries, maxBytes)
	}
	if targetBytes <= 0 {
		targetBytes = maxBytes
	}
	if targetBytes > maxBytes {
		targetBytes = maxBytes
	}
	target := targetBytes * 3 / 4
	if target < 1 {
		target = 1
	}
	var groups [][]spoolEntry
	start := 0
	var est int64
	for i, en := range entries {
		if i > start && est+en.estBytes > target {
			groups = append(groups, entries[start:i])
			start = i
			est = 0
		}
		est += en.estBytes
	}
	if start < len(entries) {
		groups = append(groups, entries[start:])
	}
	var out []spoolChunkFile
	for _, g := range groups {
		chunks, err := encodeSpoolRangeToTempFiles(spoolDir, layout, g, maxBytes)
		if err != nil {
			deleteSpoolFiles(chunkTempPaths(out))
			return nil, err
		}
		out = append(out, chunks...)
	}
	return out, nil
}

func encodeSpoolRangeToTempFiles(spoolDir string, layout *parquetLayout, entries []spoolEntry, maxBytes int64) ([]spoolChunkFile, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	outDir := filepath.Join(spoolDir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(outDir, "chunk-*.parquet")
	if err != nil {
		return nil, err
	}
	tmpPath := f.Name()
	f.Close()
	if err := writeSpoolParquetFile(tmpPath, layout, entries); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	info, err := os.Stat(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if maxBytes > 0 && info.Size() > maxBytes && len(entries) > 1 {
		_ = os.Remove(tmpPath)
		mid := len(entries) / 2
		left, err := encodeSpoolRangeToTempFiles(spoolDir, layout, entries[:mid], maxBytes)
		if err != nil {
			return nil, err
		}
		right, err := encodeSpoolRangeToTempFiles(spoolDir, layout, entries[mid:], maxBytes)
		if err != nil {
			deleteSpoolFiles(chunkTempPaths(left))
			return nil, err
		}
		return append(left, right...), nil
	}
	var rows int
	first := entries[0].cursor
	last := entries[0].cursor
	for _, en := range entries {
		rows += int(en.rows)
		if en.cursor < first {
			first = en.cursor
		}
		if en.cursor > last {
			last = en.cursor
		}
	}
	return []spoolChunkFile{{
		rows: rows, first: first, last: last, tempPath: tmpPath, size: info.Size(),
	}}, nil
}

func chunkTempPaths(chunks []spoolChunkFile) []string {
	out := make([]string, 0, len(chunks))
	for _, ch := range chunks {
		out = append(out, ch.tempPath)
	}
	return out
}

// writeSpoolParquetFile decodes the per-cursor spool Parquet files and writes
// them into one local Parquet file incrementally. The output writer flushes a
// row group every spoolFlushRows rows so peak memory does not grow with the
// number of rows in the batch.
func writeSpoolParquetFile(path string, layout *parquetLayout, entries []spoolEntry) error {
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = out.Close()
		}
	}()
	pw := parquet.NewWriter(out, layout.schema, parquet.Compression(&parquet.Snappy))
	rows := make([]parquet.Row, 256)
	rowsSinceFlush := 0
	for _, en := range entries {
		in, err := os.Open(en.path)
		if err != nil {
			return err
		}
		rd := parquet.NewReader(in)
		for {
			n, rerr := rd.ReadRows(rows)
			if n > 0 {
				if _, werr := pw.WriteRows(rows[:n]); werr != nil {
					_ = rd.Close()
					_ = in.Close()
					return werr
				}
				rowsSinceFlush += n
				for i := 0; i < n; i++ {
					rows[i] = nil
				}
				if rowsSinceFlush >= spoolFlushRows {
					if ferr := pw.Flush(); ferr != nil {
						_ = rd.Close()
						_ = in.Close()
						return ferr
					}
					rowsSinceFlush = 0
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				_ = rd.Close()
				_ = in.Close()
				return rerr
			}
		}
		_ = rd.Close()
		if err := in.Close(); err != nil {
			return err
		}
	}
	if err := pw.Close(); err != nil {
		return err
	}
	if err := out.Sync(); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 64*1024)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// moveFileShared renames src to dst when on the same filesystem, otherwise
// copies it streaming and removes src.
func moveFileShared(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Remove(src)
	return nil
}
