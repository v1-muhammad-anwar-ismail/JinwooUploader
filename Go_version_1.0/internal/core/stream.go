package core

import (
	"bytes"
	"fmt"
	"io"
	"mime/multipart"
	"net/textproto"
)

// CreateMultipartStream sekarang mengembalikan exact Content-Length untuk menembus Nginx
func CreateMultipartStream(r io.Reader, fieldName, fileName string, fileSize int64, extraParams map[string]string) (io.ReadCloser, string, int64, <-chan error) {
	pr, pw := io.Pipe()
	errChan := make(chan error, 1)

	// 1. Kalkulasi Ukuran Pasti (Content-Length)
	buf := new(bytes.Buffer)
	w := multipart.NewWriter(buf)

	for key, val := range extraParams {
		w.WriteField(key, val)
	}

	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="%s"; filename="%s"`, fieldName, fileName))
	h.Set("Content-Type", "application/octet-stream")
	w.CreatePart(h)

	headerSize := int64(buf.Len())
	w.Close()
	footerSize := int64(buf.Len()) - headerSize

	totalContentLength := headerSize + fileSize + footerSize
	contentType := w.FormDataContentType()
	boundary := w.Boundary()

	// 2. Alirkan data ke pipe background
	go func() {
		defer pw.Close()

		writer := multipart.NewWriter(pw)
		writer.SetBoundary(boundary) // Kunci boundary agar ukurannya tidak meleset

		for key, val := range extraParams {
			writer.WriteField(key, val)
		}

		part, err := writer.CreatePart(h)
		if err != nil {
			errChan <- fmt.Errorf("gagal membuat part: %w", err)
			return
		}

		if _, err := io.Copy(part, r); err != nil {
			errChan <- fmt.Errorf("gagal io.Copy stream: %w", err)
			return
		}

		if err := writer.Close(); err != nil {
			errChan <- fmt.Errorf("gagal tutup writer: %w", err)
			return
		}

		errChan <- nil
	}()

	return pr, contentType, totalContentLength, errChan
}