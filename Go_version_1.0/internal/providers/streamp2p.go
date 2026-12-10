package providers

import "io"

// UploadStreamP2P menggunakan protokol TUS via fungsi generic UploadViaTus
func UploadStreamP2P(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	baseUrl := "https://streamp2p.com/api/v1"
	watchFormat := "https://jinwoostream.playerp2p.com/#%s"
	return UploadViaTus(baseUrl, watchFormat, apiKey, proxyReader, fileName, fileSize)
}
