package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

// UploadAnonMp4 mengunggah file ke AnonMp4
func UploadAnonMp4(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	uploadURL := "https://anonmp4api.xyz/upload"

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, nil)
	defer pr.Close()

	req, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLength
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

	client := &http.Client{Timeout: 0}
	resp, err := client.Do(req)
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("koneksi terputus saat upload: %w", err)
	}
	defer resp.Body.Close()

	// Cek status HTTP lebih dulu sebelum streamErr, karena server bisa memutus stream tapi merespon 400/413
	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("server merespon dengan status %d: %s (stream err: %v)", resp.StatusCode, string(bodyBytes), streamErr)
	}

	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}

	var result struct {
		Success  bool   `json:"success"`
		WatchURL string `json:"watch_url"`
		Error    struct {
			Message string `json:"message"`
		} `json:"error"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("gagal parsing respons JSON: %w", err)
	}

	if !result.Success || result.WatchURL == "" {
		return "", fmt.Errorf("upload ditolak oleh AnonMp4: %s", result.Error.Message)
	}

	return result.WatchURL, nil
}
