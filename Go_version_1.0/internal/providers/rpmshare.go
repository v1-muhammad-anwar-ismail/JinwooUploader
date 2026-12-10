package providers

import "io"

// UploadRpmShare menggunakan protokol TUS via fungsi generic UploadViaTus
func UploadRpmShare(apiKey string, proxyReader io.ReadCloser, fileName string, fileSize int64) (string, error) {
	baseUrl := "https://rpmshare.com/api/v1"
	watchFormat := "https://jinwoostream.rpmvip.com/#%s"
	return UploadViaTus(baseUrl, watchFormat, apiKey, proxyReader, fileName, fileSize)
}
