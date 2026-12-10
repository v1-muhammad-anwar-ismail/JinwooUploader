package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

type freedlinkServerResp struct {
	Status int    `json:"status"`
	SessID string `json:"sess_id"`
	Result string `json:"result"`
}

type freedlinkUploadResp struct {
	FileCode   string `json:"file_code"`
	FileStatus string `json:"file_status"`
}

func UploadFreedlink(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	if apiKey == "" {
		proxyReader.Close()
		return "", fmt.Errorf("API Key Freedlink diwajibkan")
	}

	// Step 1: Get available server
	serverReqURL := fmt.Sprintf("https://freedl.ink/api/upload/server?key=%s", apiKey)
	serverResp, err := http.Get(serverReqURL)
	if err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal request server URL: %w", err)
	}
	defer serverResp.Body.Close()

	var serverData freedlinkServerResp
	if err := json.NewDecoder(serverResp.Body).Decode(&serverData); err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal parsing response server Freedlink: %w", err)
	}

	if serverData.Status != 200 {
		proxyReader.Close()
		return "", fmt.Errorf("Freedlink error status: %d", serverData.Status)
	}

	if serverData.Result == "" {
		proxyReader.Close()
		return "", fmt.Errorf("Freedlink tidak mengembalikan URL server")
	}

	uploadURL := serverData.Result
	sessID := serverData.SessID

	// Step 2: Prepare multipart stream
	// Note: Freedlink uses "file_0" as the field name for the file
	extraParams := map[string]string{
		"sess_id": sessID,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file_0", fileName, fileSize, extraParams)
	defer pr.Close()

	req, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLength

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

	// Freedlink returns an array of objects
	var uploadData []freedlinkUploadResp
	if err := json.Unmarshal(bodyBytes, &uploadData); err != nil {
		return "", fmt.Errorf("gagal parsing JSON. Respon asli: %s", string(bodyBytes))
	}

	if len(uploadData) == 0 {
		return "", fmt.Errorf("Freedlink mengembalikan hasil kosong")
	}

	if uploadData[0].FileStatus != "OK" {
		return "", fmt.Errorf("Freedlink upload error: %s", uploadData[0].FileStatus)
	}

	finalUrl := fmt.Sprintf("https://freedl.ink/%s", uploadData[0].FileCode)

	return finalUrl, nil
}
