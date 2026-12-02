package network

import "strings"

const VideoPath = "/v1/videos"

// VideoTaskPath accepts platform task IDs only, optionally followed by /content.
func VideoTaskPath(path string) (id string, content bool, ok bool) {
	id, ok = strings.CutPrefix(path, VideoPath+"/")
	if !ok {
		return "", false, false
	}
	id, content = strings.CutSuffix(id, "/content")
	return id, content, nodePattern.MatchString(id)
}
