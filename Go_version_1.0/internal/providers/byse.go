package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

// UploadByse menangani pengunggahan ke Byse menggunakan Two-Step API
func UploadByse(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key untuk Byse diwajibkan")
	}

	// 1. Dapatkan alamat server upload
	reqServer, err := http.NewRequest("GET", "https://api.byse.sx/upload/server?key="+apiKey, nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request server: %w", err)
	}

	serverResp, err := http.DefaultClient.Do(reqServer)
	if err != nil {
		return "", fmt.Errorf("gagal request server URL: %w", err)
	}
	defer serverResp.Body.Close()

	var serverData struct {
		Status int    `json:"status"`
		Result string `json:"result"`
	}
	if err := json.NewDecoder(serverResp.Body).Decode(&serverData); err != nil {
		return "", fmt.Errorf("gagal memecah respons server: %w", err)
	}

	if serverData.Status != 200 || serverData.Result == "" {
		return "", fmt.Errorf("server menolak request (Status %d)", serverData.Status)
	}

	uploadURL := serverData.Result

	// 2. Upload file ke server yang diberikan
	params := map[string]string{
		"key": apiKey,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}
	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength

	// Jangan pakai DefaultClient karena timeout terbatas untuk file raksasa
	client := &http.Client{Timeout: 0}
	respUpload, err := client.Do(reqUpload)
	streamErr := <-errChan

	if err != nil {
		return "", fmt.Errorf("koneksi terputus saat upload: %w", err)
	}
	if streamErr != nil {
		return "", fmt.Errorf("stream error: %w", streamErr)
	}
	defer respUpload.Body.Close()

	var uploadData struct {
		Status int `json:"status"`
		Files  []struct {
			Filecode string `json:"filecode"`
		} `json:"files"`
	}

	if err := json.NewDecoder(respUpload.Body).Decode(&uploadData); err != nil {
		return "", fmt.Errorf("berhasil upload namun gagal memecah JSON akhir: %w", err)
	}

	if uploadData.Status != 200 || len(uploadData.Files) == 0 {
		return "", fmt.Errorf("upload gagal di sisi server (Status %d)", uploadData.Status)
	}

	videoID := uploadData.Files[0].Filecode
	return fmt.Sprintf("https://byselapuix.com/d/%s", videoID), nil
}
