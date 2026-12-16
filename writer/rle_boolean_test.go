package writer

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go-source/writerfile"
	"github.com/xitongsys/parquet-go/reader"
)

// rleBooleanPyarrow is a file written by pyarrow with an optional BOOLEAN
// column "flag" = [true, false, true, true, false, null, true] in one RLE
// encoded data page (bit width 1).
const rleBooleanPyarrow = "UEFSMRUAFRgVGCwVDhUGFQYVBhwYAQEYAQAWAigBARgBABERAAAAAgAAAANfAgAAAAMtFQQZLDUAGAZzY2hlbWEVAgAVACUCGARmbGFnABYOGRwZHCYAHBUAGRUGGRgEZmxhZxUAFg4WXhZeJgg8GAEBGAEAFgIoAQEYAQAREQAZHBUAFQYVAgA8KQYZJgIMAAAAFl4WDiYIFl4AGRwYDEFSUk9XOnNjaGVtYRigAS8vLy8vM0FBQUFBUUFBQUFBQUFLQUF3QUJnQUZBQWdBQ2dBQUFBQUJCQUFNQUFBQUNBQUlBQUFBQkFBSUFBQUFCQUFBQUFFQUFBQVVBQUFBRUFBVUFBZ0FCZ0FIQUF3QUFBQVFBQkFBQUFBQUFBRUdFQUFBQUJ3QUFBQUVBQUFBQUFBQUFBUUFBQUJtYkdGbkFBQUFBQVFBQkFBRUFBQUEAGCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI1LjAuMRkcHAAAAEUBAABQQVIx"

func TestReadRLEBooleanFromPyarrow(t *testing.T) {
	data, err := base64.StdEncoding.DecodeString(rleBooleanPyarrow)
	assert.NoError(t, err)
	pf, err := buffer.NewBufferFile(data)
	assert.NoError(t, err)
	pr, err := reader.NewParquetColumnReader(pf, 1)
	assert.NoError(t, err)
	defer pr.ReadStop()

	vals, _, _, err := pr.ReadColumnByIndex(0, pr.GetNumRows())
	assert.NoError(t, err)
	assert.Equal(t, []interface{}{true, false, true, true, false, nil, true}, vals)
}

func TestRLEBooleanRoundTrip(t *testing.T) {
	type Entry struct {
		B    bool  `parquet:"name=b, type=BOOLEAN, encoding=RLE"`
		OptB *bool `parquet:"name=opt_b, type=BOOLEAN, encoding=RLE"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, new(Entry), 1)
	assert.NoError(t, err)

	const n = 300
	want := make([]Entry, n)
	for i := range want {
		want[i].B = i%3 == 0
		if i%7 != 0 {
			v := i%2 == 0
			want[i].OptB = &v
		}
		assert.NoError(t, pw.Write(want[i]))
	}
	assert.NoError(t, pw.WriteStop())

	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.NoError(t, err)
	pr, err := reader.NewParquetReader(pf, new(Entry), 1)
	assert.NoError(t, err)
	defer pr.ReadStop()

	got := make([]Entry, n)
	assert.NoError(t, pr.Read(&got))
	assert.Equal(t, want, got)
}
