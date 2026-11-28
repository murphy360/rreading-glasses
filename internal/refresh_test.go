package internal

import (
	"context"
	"encoding/json"
	"iter"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// TestIncompleteAuthorRefreshRetried checks that an author refresh which
// failed part way is not kept as the author's full list of works, and that the
// next request for the author refreshes it again.
func TestIncompleteAuthorRefreshRetried(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		retry bool
	}{
		{name: "with retry", retry: true},
		{name: "without retry", retry: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()

			authorID := int64(1000)
			first := workResource{ForeignID: 1, Books: []bookResource{{ForeignID: 100}}}
			second := workResource{ForeignID: 2, Books: []bookResource{{ForeignID: 200}}}
			author := AuthorResource{ForeignID: authorID, Works: []workResource{first}}
			first.Authors = []AuthorResource{{ForeignID: authorID}}
			second.Authors = []AuthorResource{{ForeignID: authorID}}

			authorBytes, err := json.Marshal(author)
			require.NoError(t, err)
			firstBytes, err := json.Marshal(first)
			require.NoError(t, err)
			secondBytes, err := json.Marshal(second)
			require.NoError(t, err)

			getter := NewMockgetter(gomock.NewController(t))
			opts := []ControllerOption{}
			if tt.retry {
				opts = append(opts, WithIncompleteAuthorRetry())
			}
			ctrl, err := NewController(newMemoryCache(), getter, nil, nil, opts...)
			require.NoError(t, err)
			go ctrl.Run(ctx)

			authorFetches := atomic.Int32{}
			getter.EXPECT().GetAuthor(gomock.Any(), authorID).DoAndReturn(func(context.Context, int64) ([]byte, error) {
				authorFetches.Add(1)
				return authorBytes, nil
			}).AnyTimes()
			getter.EXPECT().GetBook(gomock.Any(), int64(100), gomock.Any()).Return(firstBytes, int64(1), authorID, nil).AnyTimes()
			getter.EXPECT().GetBook(gomock.Any(), int64(200), gomock.Any()).Return(secondBytes, int64(2), authorID, nil).AnyTimes()
			getter.EXPECT().GetWork(gomock.Any(), int64(1), gomock.Any()).Return(firstBytes, authorID, nil).AnyTimes()
			getter.EXPECT().GetWork(gomock.Any(), int64(2), gomock.Any()).Return(secondBytes, authorID, nil).AnyTimes()

			// The first listing gets one page and is then throttled. The
			// second listing gets everything.
			listings := atomic.Int32{}
			getter.EXPECT().GetAuthorBooks(gomock.Any(), authorID).DoAndReturn(func(ctx context.Context, _ int64) iter.Seq[int64] {
				n := listings.Add(1)
				return func(yield func(int64) bool) {
					if !yield(100) {
						return
					}
					if n == 1 {
						refreshFailed(ctx, statusErr(http.StatusTooManyRequests))
						return
					}
					yield(200)
				}
			}).AnyTimes()

			works := func() int {
				b, _, err := ctrl.GetAuthor(ctx, authorID)
				require.NoError(t, err)
				var a AuthorResource
				require.NoError(t, json.Unmarshal(b, &a))
				return len(a.Works)
			}

			// First request: cache miss, refresh runs and is cut short.
			assert.Equal(t, 1, works())
			// Wait for it to finish. (waitForDenorm's pending-edge gauge can
			// stay above zero, so it isn't used here.)
			require.Eventually(t, func() bool {
				return listings.Load() >= 1 && ctrl.metrics.refreshWaitingGet() == 0
			}, 5*time.Second, 10*time.Millisecond)

			if !tt.retry {
				// Upstream behaviour: the partial list is cached as the truth.
				assert.Equal(t, 1, works())
				time.Sleep(100 * time.Millisecond)
				assert.Equal(t, int32(1), listings.Load())
				assert.Equal(t, int32(1), authorFetches.Load())
				return
			}

			// The next request (ours, or one the denormalizer makes) refreshes
			// again, and this time it completes.
			require.Eventually(t, func() bool { return works() == 2 }, 5*time.Second, 10*time.Millisecond)

			// A complete refresh is cached as usual.
			assert.Equal(t, int32(2), authorFetches.Load())
			assert.Equal(t, int32(2), listings.Load())
		})
	}
}
