package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

type pixeldrainResponse struct {
	Success bool   `json:"success"`
	ID      string `json:"id"`
	Message string `json:"message"`
}

func UploadPixeldrain(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, nil)
	defer pr.Close()

	req, err := http.NewRequest("POST", "https://pixeldrain.com/api/file", pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLength // KUNCI UTAMA ANTI-ERROR

	if apiKey != "" {
		req.SetBasicAuth("", apiKey)
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("request HTTP gagal: %w", err)
	}
	defer resp.Body.Close()

	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}

	bodyBytes, _ := io.ReadAll(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("server menolak status %s. Detail: %s", resp.Status, string(bodyBytes))
	}

	var parsedResp pixeldrainResponse
	if err := json.Unmarshal(bodyBytes, &parsedResp); err != nil {
		return "", fmt.Errorf("gagal parsing JSON. Respon asli: %s", string(bodyBytes))
	}

	if !parsedResp.Success {
		return "", fmt.Errorf("error dari server: %s", parsedResp.Message)
	}

	return fmt.Sprintf("https://pixeldrain.com/u/%s", parsedResp.ID), nil
}