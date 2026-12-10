package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

// UploadHydrax mengunggah file ke Hydrax / Abyss.to
func UploadHydrax(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key untuk Hydrax diwajibkan")
	}

	uploadURL := fmt.Sprintf("http://up.hydrax.net/%s", apiKey)

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, nil)
	defer pr.Close()

	req, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLength
	req.Header.Set("User-Agent", "JinwooUploader/1.0")

	client := &http.Client{Timeout: 0}
	resp, err := client.Do(req)
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("koneksi terputus saat upload: %w", err)
	}
	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("server merespon dengan status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	bodyBytes, _ := io.ReadAll(resp.Body)

	var result struct {
		Status bool   `json:"status"`
		Slug   string `json:"slug"`
		Msg    string `json:"msg"`
	}

	if err := json.Unmarshal(bodyBytes, &result); err != nil {
		return "", fmt.Errorf("gagal parsing respons JSON Hydrax: %w (raw: %s)", err, string(bodyBytes))
	}

	if !result.Status || result.Slug == "" {
		return "", fmt.Errorf("upload ditolak oleh Hydrax: %s (raw: %s)", result.Msg, string(bodyBytes))
	}

	return fmt.Sprintf("https://abyssplayer.com/%s", result.Slug), nil
}
