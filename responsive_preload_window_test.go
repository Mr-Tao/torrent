package torrent

import (
	"testing"
)

const (
	preloadTestPieceLength int64 = 2 << 20
	preloadTestChunkLength int64 = 16 << 10
)

// A responsive reader with SetReadahead(0) is used by TorrServer's
// preload path, including the end-of-file probe. It must not constrain
// the entire swarm to requesting just one 16 KiB chunk at a time.
func TestResponsiveZeroReadaheadRequestsCurrentPiece(t *testing.T) {
	cn := chokeFixture(1)
	defer stopChokeFixture(cn)

	r := &reader{
		t:          cn.t,
		responsive: true,
		offset:     0,
		length:     preloadTestPieceLength,
		readahead:  0,
	}
	cn.t.readers = map[*reader]struct{}{r: {}}

	var got []request
	if ok := cn.iterPendingRequests(0, func(req request) bool {
		got = append(got, req)
		return true
	}); !ok {
		t.Fatal("request iterator stopped unexpectedly")
	}

	// Previously only the first chunk was emitted; the next request
	// required waiting for a Read to advance the responsive window.
	const wantChunks = int(preloadTestPieceLength / preloadTestChunkLength)
	if len(got) != wantChunks {
		t.Fatalf("zero readahead produced %d requests, want %d", len(got), wantChunks)
	}
	for i, req := range got {
		if req.Index != 0 ||
			int64(req.Begin) != int64(i)*preloadTestChunkLength ||
			int64(req.Length) != preloadTestChunkLength {
			t.Fatalf("chunk %d: unexpected request %+v", i, req)
		}
	}
}

// A reader part-way through a piece should request the remaining chunks
// of that piece, without fetching earlier chunks behind the current position.
func TestResponsiveZeroReadaheadStartsAtReaderPosition(t *testing.T) {
	cn := chokeFixture(1)
	defer stopChokeFixture(cn)

	const position = 11 * preloadTestChunkLength
	r := &reader{
		t:          cn.t,
		responsive: true,
		length:     preloadTestPieceLength,
		pos:        position,
		readahead:  0,
	}
	cn.t.readers = map[*reader]struct{}{r: {}}

	var got []request
	cn.iterPendingRequests(0, func(req request) bool {
		got = append(got, req)
		return true
	})
	const wantChunks = int((preloadTestPieceLength - position) / preloadTestChunkLength)
	if len(got) != wantChunks {
		t.Fatalf("mid-piece: got %d chunks, want %d", len(got), wantChunks)
	}
	if len(got) == 0 || int64(got[0].Begin) != position ||
		int64(got[len(got)-1].Begin) != preloadTestPieceLength-preloadTestChunkLength {
		t.Fatalf("unexpected first/last chunk: %v", got)
	}
}

// The minimum one-piece lookahead must still respect the file boundaries.
// A small file starting near the end of one torrent piece crosses into
// the next piece but must not request chunks outside its own byte range.
func TestResponsiveZeroReadaheadClampsToFileBounds(t *testing.T) {
	cn := chokeFixture(2)
	defer stopChokeFixture(cn)

	r := &reader{
		t:          cn.t,
		responsive: true,
		offset:     preloadTestPieceLength - 2*preloadTestChunkLength,
		length:     5 * preloadTestChunkLength,
		readahead:  0,
	}
	cn.t.readers = map[*reader]struct{}{r: {}}

	cases := []struct {
		piece pieceIndex
		first int64
		count int
	}{
		{0, preloadTestPieceLength - 2*preloadTestChunkLength, 2},
		{1, 0, 3},
	}
	for _, tc := range cases {
		var got []request
		cn.iterPendingRequests(tc.piece, func(req request) bool {
			got = append(got, req)
			return true
		})
		if len(got) != tc.count {
			t.Fatalf("piece %d: got %d requests, want %d", tc.piece, len(got), tc.count)
		}
		for i, req := range got {
			if pieceIndex(req.Index) != tc.piece ||
				int64(req.Begin) != tc.first+int64(i)*preloadTestChunkLength {
				t.Fatalf("piece %d chunk %d: unexpected request %+v", tc.piece, i, req)
			}
		}
	}
}

// Preserve stock behavior when no responsive reader participates:
// all missing chunks in the piece are available for scheduling.
func TestRequestIteratorNonResponsiveFallback(t *testing.T) {
	cn := chokeFixture(1)
	defer stopChokeFixture(cn)

	cn.t.readers = map[*reader]struct{}{
		&reader{t: cn.t, length: preloadTestPieceLength}: {},
	}
	var count int
	cn.iterPendingRequests(0, func(req request) bool {
		count++
		return true
	})
	if want := int(preloadTestPieceLength / preloadTestChunkLength); count != want {
		t.Fatalf("non-responsive reader produced %d chunks, want %d", count, want)
	}
}

func TestResponsiveExplicitReadaheadPreserved(t *testing.T) {
	cn := chokeFixture(1)
	defer stopChokeFixture(cn)

	const pieceLength int64 = 64 << 20
	const readahead int64 = 2 << 20
	*cn.t.length = pieceLength
	cn.t.info.Length = pieceLength
	cn.t.info.PieceLength = pieceLength

	r := &reader{
		t: cn.t, responsive: true, length: pieceLength, readahead: readahead,
	}
	cn.t.readers = map[*reader]struct{}{r: {}}

	var count int
	cn.iterPendingRequests(0, func(req request) bool {
		count++
		return true
	})
	if want := int(readahead / preloadTestChunkLength); count != want {
		t.Fatalf("explicit readahead produced %d requests, want %d", count, want)
	}
}

func TestResponsiveZeroReadaheadBoundedForLargePiece(t *testing.T) {
	cn := chokeFixture(1)
	defer stopChokeFixture(cn)

	const pieceLength int64 = 64 << 20
	*cn.t.length = pieceLength
	cn.t.info.Length = pieceLength
	cn.t.info.PieceLength = pieceLength

	r := &reader{t: cn.t, responsive: true, length: pieceLength}
	cn.t.readers = map[*reader]struct{}{r: {}}

	var count int
	cn.iterPendingRequests(0, func(req request) bool {
		count++
		return true
	})
	if want := int((2 << 20) / preloadTestChunkLength); count != want {
		t.Fatalf("large piece zero readahead produced %d requests, want %d", count, want)
	}
}
