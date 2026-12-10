package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

// UploadStreamHG mengunggah file ke StreamHG
func UploadStreamHG(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key untuk StreamHG diwajibkan")
	}

	// 1. Dapatkan Server Upload
	serverURL := fmt.Sprintf("https://streamhgapi.com/api/upload/server?key=%s", apiKey)
	reqServer, err := http.NewRequest("GET", serverURL, nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request server: %w", err)
	}

	client := &http.Client{}
	respServer, err := client.Do(reqServer)
	if err != nil {
		return "", fmt.Errorf("gagal menghubungi StreamHG API: %w", err)
	}
	defer respServer.Body.Close()

	var serverResult struct {
		Msg    string `json:"msg"`
		Status int    `json:"status"`
		Result string `json:"result"`
	}

	if err := json.NewDecoder(respServer.Body).Decode(&serverResult); err != nil {
		return "", fmt.Errorf("gagal parsing respons server: %w", err)
	}

	if serverResult.Status != 200 || serverResult.Result == "" {
		return "", fmt.Errorf("gagal mendapatkan server upload: %s", serverResult.Msg)
	}

	uploadURL := serverResult.Result

	// 2. Upload file ke server yang didapatkan
	params := map[string]string{
		"key": apiKey,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload: %w", err)
	}

	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength
	reqUpload.Header.Set("User-Agent", "JinwooUploader/1.0")

	clientUpload := &http.Client{Timeout: 0}
	respUpload, err := clientUpload.Do(reqUpload)
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("koneksi terputus saat upload: %w", err)
	}
	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}
	defer respUpload.Body.Close()

	if respUpload.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(respUpload.Body)
		return "", fmt.Errorf("server merespon dengan status %d: %s", respUpload.StatusCode, string(bodyBytes))
	}

	var uploadResult struct {
		Msg    string `json:"msg"`
		Status int    `json:"status"`
		Files  []struct {
			Filecode string `json:"filecode"`
			Status   string `json:"status"`
		} `json:"files"`
	}

	if err := json.NewDecoder(respUpload.Body).Decode(&uploadResult); err != nil {
		return "", fmt.Errorf("gagal parsing respons upload: %w", err)
	}

	if uploadResult.Status != 200 || len(uploadResult.Files) == 0 || uploadResult.Files[0].Filecode == "" {
		return "", fmt.Errorf("upload ditolak oleh StreamHG: %s", uploadResult.Msg)
	}

	fileCode := uploadResult.Files[0].Filecode
	return fmt.Sprintf("https://hgcloud.to/%s", fileCode), nil
}
