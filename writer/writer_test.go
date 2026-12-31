package writer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/assert"
	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go-source/writerfile"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/reader"
	"github.com/xitongsys/parquet-go/source"
)

// TestNullCountsFromColumnIndex tests that NullCounts is correctly set in the ColumnIndex.
func TestNullCountsFromColumnIndex(t *testing.T) {
	type Entry struct {
		X *int64 `parquet:"name=x, type=INT64"`
		Y *int64 `parquet:"name=y, type=INT64"`
		Z *int64 `parquet:"name=z, type=INT64, omitstats=true"`
		U int64  `parquet:"name=u, type=INT64"`
		V int64  `parquet:"name=v, type=INT64, omitstats=true"`
	}

	type Expect struct {
		IsSetNullCounts bool
		NullCounts      []int64
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, new(Entry), 1)
	assert.NoError(t, err)

	entries := []Entry{
		{val(0), val(0), val(0), 1, 1},
		{nil, val(1), val(1), 2, 2},
		{nil, nil, nil, 3, 3},
	}
	for _, entry := range entries {
		assert.NoError(t, pw.Write(entry))
	}
	assert.NoError(t, pw.WriteStop())

	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.Nil(t, err)
	defer func() {
		assert.NoError(t, pf.Close())
	}()
	pr, err := reader.NewParquetReader(pf, nil, 1)
	assert.Nil(t, err)

	assert.Nil(t, pr.ReadFooter())

	assert.Equal(t, 1, len(pr.Footer.RowGroups))
	chunks := pr.Footer.RowGroups[0].GetColumns()
	assert.Equal(t, 5, len(chunks))

	expects := []Expect{
		{true, []int64{2}},
		{true, []int64{1}},
		{false, nil},
		{true, []int64{0}},
		{false, nil},
	}
	for i, chunk := range chunks {
		colIdx, err := readColumnIndex(pr.PFile, *chunk.ColumnIndexOffset)
		assert.NoError(t, err)
		assert.Equal(t, expects[i].IsSetNullCounts, colIdx.IsSetNullCounts())
		assert.Equal(t, expects[i].NullCounts, colIdx.GetNullCounts())
	}
}

// TestAllNullCountsFromColumnIndex tests that NullCounts is correctly set in the ColumnIndex if a field contains null value only.
func TestAllNullCountsFromColumnIndex(t *testing.T) {
	type Entry struct {
		X *int64 `parquet:"name=x, type=INT64"`
		Y *int64 `parquet:"name=z, type=INT64"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, new(Entry), 1)
	assert.NoError(t, err)

	entries := []Entry{
		{val(0), nil},
		{val(1), nil},
		{val(2), nil},
		{val(3), nil},
		{val(4), nil},
		{val(5), nil},
	}
	for _, entry := range entries {
		assert.NoError(t, pw.Write(entry))
	}
	assert.NoError(t, pw.WriteStop())

	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.Nil(t, err)
	defer func() {
		assert.NoError(t, pf.Close())
	}()
	pr, err := reader.NewParquetReader(pf, nil, 1)
	assert.Nil(t, err)

	assert.Nil(t, pr.ReadFooter())

	assert.Equal(t, 1, len(pr.Footer.RowGroups))
	columns := pr.Footer.RowGroups[0].GetColumns()
	assert.Equal(t, 2, len(columns))

	colIdx, err := readColumnIndex(pr.PFile, *columns[0].ColumnIndexOffset)
	assert.NoError(t, err)
	assert.Equal(t, true, colIdx.IsSetNullCounts())
	assert.Equal(t, []int64{0}, colIdx.GetNullCounts())

	colIdx, err = readColumnIndex(pr.PFile, *columns[1].ColumnIndexOffset)
	assert.NoError(t, err)
	assert.Equal(t, true, colIdx.IsSetNullCounts())
	assert.Equal(t, []int64{6}, colIdx.GetNullCounts())
}

func readColumnIndex(pf source.ParquetFile, offset int64) (*parquet.ColumnIndex, error) {
	colIdx := parquet.NewColumnIndex()
	tpf := thrift.NewTCompactProtocolFactoryConf(nil)
	triftReader := source.ConvertToThriftReader(pf, offset)
	protocol := tpf.GetProtocol(triftReader)
	err := colIdx.Read(context.Background(), protocol)
	if err != nil {
		return nil, err
	}
	return colIdx, nil
}

func val(x int64) *int64 {
	y := x
	return &y
}

func TestZeroRows(t *testing.T) {
	type test struct {
		ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		ColB string `parquet:"name=col_b, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	}

	var err error
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//defer fw.Close()

	// write
	pw, err := NewParquetWriter(fw, new(test), 1)
	assert.NoError(t, err)

	err = pw.WriteStop()
	assert.NoError(t, err)
	assert.NoError(t, fw.Close())

	// read
	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, pf.Close())
	}()
	pr, err := reader.NewParquetReader(pf, new(test), 1)
	assert.NoError(t, err)

	assert.Equal(t, int64(0), pr.GetNumRows())
}

type test struct {
	ColA string `parquet:"name=col_a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ColB string `parquet:"name=col_b, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

// TestNullCountsFromColumnIndex tests that NullCounts is correctly set in the ColumnIndex.
func TestDoubleWriteStop(t *testing.T) {
	var err error
	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	//defer fw.Close()

	// write
	pw, err := NewParquetWriter(fw, new(test), 1)
	assert.NoError(t, err)

	for i := 0; i < 3; i++ {
		stu := test{
			ColA: fmt.Sprintf("cola_%d", i),
			ColB: fmt.Sprintf("colb_%d", i),
		}
		assert.NoError(t, pw.Write(stu))
	}

	err = pw.WriteStop()
	assert.NoError(t, err)

	err = pw.WriteStop()
	assert.NoError(t, err)

	assert.NoError(t, fw.Close())

	// read
	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, pf.Close())
	}()
	pr, err := reader.NewParquetReader(pf, new(test), 1)
	assert.NoError(t, err)

	num := int(pr.GetNumRows())
	rows := make([]test, num)
	err = pr.Read(&rows)
	assert.NoError(t, err)

	pr.ReadStop()
}

var testWriteErr = errors.New("test error")

type invalidFile struct {
	source.ParquetFile
}

func (m *invalidFile) Write(data []byte) (n int, err error) {
	return 0, testWriteErr
}

func TestNewWriterWithInvaidFile(t *testing.T) {
	pw, err := NewParquetWriter(&invalidFile{}, new(test), 1)
	assert.Nil(t, pw)
	assert.ErrorIs(t, err, testWriteErr)
}

func TestDictNullCountAndFloatNaNStatistics(t *testing.T) {
	type Row struct {
		DictNonNullFirst *string `parquet:"name=dict_non_null_first, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		DictNullFirst    *string `parquet:"name=dict_null_first, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
		F64MidNaN        float64 `parquet:"name=f64_mid_nan, type=DOUBLE"`
		F64LeadNaN       float64 `parquet:"name=f64_lead_nan, type=DOUBLE"`
		F64AllNaN        float64 `parquet:"name=f64_all_nan, type=DOUBLE"`
		F32MidNaN        float32 `parquet:"name=f32_mid_nan, type=FLOAT"`
		F32LeadNaN       float32 `parquet:"name=f32_lead_nan, type=FLOAT"`
		F32AllNaN        float32 `parquet:"name=f32_all_nan, type=FLOAT"`
	}

	var buf bytes.Buffer
	fw := writerfile.NewWriterFile(&buf)
	pw, err := NewParquetWriter(fw, new(Row), 1)
	assert.NoError(t, err)

	a, b := "a", "b"
	nan32 := float32(math.NaN())
	rows := []Row{
		{&a, nil, 1.0, math.NaN(), math.NaN(), 1.0, nan32, nan32},
		{nil, &a, math.NaN(), 1.0, math.NaN(), nan32, 1.0, nan32},
		{&b, &b, 100.0, 100.0, math.NaN(), 100.0, 100.0, nan32},
	}
	for _, r := range rows {
		assert.NoError(t, pw.Write(r))
	}
	assert.NoError(t, pw.WriteStop())
	assert.NoError(t, fw.Close())

	pf, err := buffer.NewBufferFile(buf.Bytes())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, pf.Close()) }()

	pr, err := reader.NewParquetReader(pf, nil, 1)
	assert.NoError(t, err)
	assert.NoError(t, pr.ReadFooter())

	cols := pr.Footer.RowGroups[0].GetColumns()
	assert.Equal(t, int64(1), cols[0].MetaData.Statistics.GetNullCount())
	assert.Equal(t, int64(1), cols[1].MetaData.Statistics.GetNullCount())

	f64Val := func(b []byte) float64 { return math.Float64frombits(binary.LittleEndian.Uint64(b)) }
	f32Val := func(b []byte) float32 { return math.Float32frombits(binary.LittleEndian.Uint32(b)) }

	for _, idx := range []int{2, 3} {
		assert.Equal(t, 1.0, f64Val(cols[idx].MetaData.Statistics.GetMinValue()))
		assert.Equal(t, 100.0, f64Val(cols[idx].MetaData.Statistics.GetMaxValue()))
	}
	assert.False(t, cols[4].MetaData.Statistics.IsSetMinValue())
	assert.False(t, cols[4].MetaData.Statistics.IsSetMaxValue())

	for _, idx := range []int{5, 6} {
		assert.Equal(t, float32(1.0), f32Val(cols[idx].MetaData.Statistics.GetMinValue()))
		assert.Equal(t, float32(100.0), f32Val(cols[idx].MetaData.Statistics.GetMaxValue()))
	}
	assert.False(t, cols[7].MetaData.Statistics.IsSetMinValue())
	assert.False(t, cols[7].MetaData.Statistics.IsSetMaxValue())
}
