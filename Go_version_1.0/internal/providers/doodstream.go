package providers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"jinwoo-uploader/internal/core"
)

type doodstreamServerResp struct {
	Msg    string `json:"msg"`
	Result string `json:"result"`
}

type doodstreamUploadResp struct {
	Msg    string `json:"msg"`
	Result []struct {
		DownloadURL    string `json:"download_url"`
		ProtectedEmbed string `json:"protected_embed"`
	} `json:"result"`
}

func UploadDoodstream(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	if apiKey == "" {
		proxyReader.Close()
		return "", fmt.Errorf("API Key Doodstream diwajibkan")
	}

	// Langkah 1: Gunakan ?key=
	serverReqURL := fmt.Sprintf("https://doodstream.com/api/upload/server?key=%s", apiKey)
	serverResp, err := http.Get(serverReqURL)
	if err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal request server URL: %w", err)
	}
	defer serverResp.Body.Close()

	var serverData doodstreamServerResp
	if err := json.NewDecoder(serverResp.Body).Decode(&serverData); err != nil {
		proxyReader.Close()
		return "", fmt.Errorf("gagal parsing response server: %w", err)
	}

	if serverData.Result == "" {
		proxyReader.Close()
		return "", fmt.Errorf("Doodstream tidak mengembalikan URL server")
	}

	// PERBAIKAN FATAL: Doodstream meminta API key disisipkan sebagai param URL tanpa nama kunci
	// Contoh: https://xxx.cloudatacdn.com/upload/01?{your_api_key}
	var uploadURL string
	if strings.Contains(serverData.Result, "?") {
		uploadURL = fmt.Sprintf("%s&%s", serverData.Result, apiKey)
	} else {
		uploadURL = fmt.Sprintf("%s?%s", serverData.Result, apiKey)
	}

	extraParams := map[string]string{"api_key": apiKey}
	pr, contentType, contentLength, errChan := core.CreateMultipartStream(proxyReader, "file", fileName, fileSize, extraParams)
	defer pr.Close()

	req, err := http.NewRequest("POST", uploadURL, pr)
	if err != nil {
		return "", fmt.Errorf("gagal membuat request: %w", err)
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

	var uploadData doodstreamUploadResp
	if err := json.Unmarshal(bodyBytes, &uploadData); err != nil {
		return "", fmt.Errorf("gagal parsing JSON. Respon asli: %s", string(bodyBytes))
	}

	if len(uploadData.Result) == 0 {
		return "", fmt.Errorf("Doodstream mengembalikan hasil kosong")
	}

	return uploadData.Result[0].DownloadURL, nil
}