package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

// UploadVidara menangani pengunggahan ke Vidara API v1
func UploadVidara(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	defer proxyReader.Close()

	if apiKey == "" {
		return "", fmt.Errorf("API Key untuk Vidara diwajibkan")
	}

	// 1. Dapatkan alamat server upload
	reqServer, err := http.NewRequest("GET", "https://api.vidara.so/v1/upload/server?api_key="+apiKey, nil)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request server: %w", err)
	}

	serverResp, err := http.DefaultClient.Do(reqServer)
	if err != nil {
		return "", fmt.Errorf("gagal request server URL: %w", err)
	}
	defer serverResp.Body.Close()

	var serverData struct {
		Status int `json:"status"`
		Result struct {
			UploadServer string `json:"upload_server"`
		} `json:"result"`
	}
	if err := json.NewDecoder(serverResp.Body).Decode(&serverData); err != nil {
		return "", fmt.Errorf("gagal memecah respons server: %w", err)
	}

	if serverData.Status != 200 || serverData.Result.UploadServer == "" {
		return "", fmt.Errorf("server Vidara menolak request (Status %d)", serverData.Status)
	}

	uploadURL := serverData.Result.UploadServer

	// 2. Upload file ke server yang diberikan
	params := map[string]string{
		"api_key": apiKey,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, params)
	defer pr.Close()

	reqUpload, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
	}
	reqUpload.Header.Set("Content-Type", contentType)
	reqUpload.ContentLength = contentLength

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
		Status   int    `json:"status"`
		Filecode string `json:"filecode"`
		Result   struct {
			Filecode string `json:"filecode"`
			Url      string `json:"url"`
		} `json:"result"`
	}

	if err := json.NewDecoder(respUpload.Body).Decode(&uploadData); err != nil {
		return "", fmt.Errorf("berhasil upload namun gagal memecah JSON akhir: %w", err)
	}

	// Terkadang API mengembalikan filecode di root, terkadang di dalam result
	videoID := uploadData.Filecode
	if videoID == "" {
		videoID = uploadData.Result.Filecode
	}

	if videoID == "" {
		return "", fmt.Errorf("upload gagal di sisi server Vidara (Status %d)", uploadData.Status)
	}

	return videoID, nil
}
