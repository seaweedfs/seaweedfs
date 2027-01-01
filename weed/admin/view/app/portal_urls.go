package app

import "net/url"

func portalBucketURL(bucket, prefix, token string) string {
	query := url.Values{}
	if prefix != "" {
		query.Set("prefix", prefix)
	}
	if token != "" {
		query.Set("token", token)
	}
	target := "/portal/buckets/" + url.PathEscape(bucket)
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	return target
}

func portalDownloadURL(bucket, key string) string {
	return "/portal/buckets/" + url.PathEscape(bucket) + "/download?key=" + url.QueryEscape(key)
}
