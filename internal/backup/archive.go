package backup

import (
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mongodump --archive --gzip succeeds for a missing database. Its archive
// has a header followed immediately by the end-of-metadata marker. Even a
// zero-document collection or a view has its own BSON metadata record.
const (
	archiveMagic       = 0x8199e26d
	endOfMetadata      = 0xffffffff
	maxArchiveDocument = 16 << 20
)

func readArchiveDocument(r io.Reader) (bson.Raw, error) {
	var size uint32
	if err := binary.Read(r, binary.LittleEndian, &size); err != nil {
		return nil, err
	}
	if size == endOfMetadata {
		return nil, errors.New("MongoDB archive contains no collection metadata")
	}
	// Bound the allocation before using the length from the stream.
	if size < 5 || size > maxArchiveDocument {
		return nil, errors.New("invalid MongoDB archive metadata size")
	}
	doc := make(bson.Raw, size)
	binary.LittleEndian.PutUint32(doc, size)
	if _, err := io.ReadFull(r, doc[4:]); err != nil {
		return nil, err
	}
	if err := doc.Validate(); err != nil {
		return nil, errors.New("invalid MongoDB archive BSON")
	}
	return doc, nil
}

// Stream the original compressed bytes to dst while validating the archive.
// gzip.Reader verifies each member's CRC and size only when read to EOF.
func copyArchive(dst io.Writer, src io.Reader, db string) error {
	z, err := gzip.NewReader(io.TeeReader(src, dst))
	if err == io.EOF {
		return errors.New("empty MongoDB archive")
	}
	if err != nil {
		return fmt.Errorf("open compressed MongoDB archive: %w", err)
	}
	defer z.Close()
	if err := checkArchivePrelude(z, db); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, z); err != nil {
		return fmt.Errorf("verify compressed MongoDB archive: %w", err)
	}
	return nil
}

func checkArchivePrelude(z io.Reader, db string) error {
	var magic uint32
	if err := binary.Read(z, binary.LittleEndian, &magic); err != nil {
		return err
	}
	if magic != archiveMagic {
		return errors.New("invalid MongoDB archive signature")
	}
	header, err := readArchiveDocument(z)
	if err != nil {
		return err
	}
	if version, _ := header.Lookup("version").StringValueOK(); version != "0.1" {
		return errors.New("unsupported MongoDB archive format version")
	}
	first, err := readArchiveDocument(z)
	if err != nil {
		return err
	}
	name, _ := first.Lookup("collection").StringValueOK()
	database, ok := first.Lookup("db").StringValueOK()
	if name == "" || !ok || (db != "" && database != db) {
		return errors.New("invalid or unexpected MongoDB archive collection")
	}
	return nil
}
