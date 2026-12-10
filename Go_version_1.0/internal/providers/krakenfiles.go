package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"jinwoo-uploader/internal/core"
)

type krakenfilesServerResp struct {
	Status int `json:"status"`
	Data   struct {
		URL               string `json:"url"`
		ServerAccessToken string `json:"serverAccessToken"`
	} `json:"data"`
	Message string `json:"message"` // For error responses
}

type krakenfilesUploadResp struct {
	Status int `json:"status"`
	Data   struct {
		URL      string `json:"url"`
		Hash     string `json:"hash"`
		Title    string `json:"title"`
		EmbedUrl string `json:"embedUrl"`
	} `json:"data"`
	Message string `json:"message"` // For error responses
}

func UploadKrakenfiles(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	// Step 1: Get available server
	reqServer, err := http.NewRequest("GET", "https://krakenfiles.com/api/server/available", nil)
	if err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal membuat request server: %w", err)
	}

	if apiKey != "" {
		reqServer.Header.Set("X-AUTH-TOKEN", apiKey)
	}

	serverResp, err := http.DefaultClient.Do(reqServer)
	if err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal request server URL: %w", err)
	}
	defer serverResp.Body.Close()

	var serverData krakenfilesServerResp
	if err := json.NewDecoder(serverResp.Body).Decode(&serverData); err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal parsing response server Krakenfiles: %w", err)
	}

	if serverData.Status != 200 {
		proxyReader.Close()
		return "", fmt.Errorf("Krakenfiles error: %s", serverData.Message)
	}

	uploadURL := serverData.Data.URL
	serverToken := serverData.Data.ServerAccessToken

	// Step 2: Prepare multipart stream
	extraParams := map[string]string{
		"serverAccessToken": serverToken,
	}

	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, extraParams)
	defer pr.Close()

	req, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request upload: %w", err)
	}

	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLength

	if apiKey != "" {
		req.Header.Set("X-AUTH-TOKEN", apiKey)
	}

	client := &http.Client{}
	resp, err := client.Do(req)

	// Wait for the stream to finish before checking errors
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

	var uploadData krakenfilesUploadResp
	if err := json.Unmarshal(bodyBytes, &uploadData); err != nil {
		return "", fmt.Errorf("gagal parsing JSON. Respon asli: %s", string(bodyBytes))
	}

	if uploadData.Status != 200 {
		return "", fmt.Errorf("Krakenfiles upload error: %s", uploadData.Message)
	}

	// According to docs, Data might contain URL or EmbedUrl. Let's return the URL or EmbedUrl.
	finalUrl := uploadData.Data.URL
	if finalUrl == "" {
		finalUrl = uploadData.Data.EmbedUrl
	}

	return finalUrl, nil
}
