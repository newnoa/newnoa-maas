package network

import (
	"strconv"
	"strings"
)

const MusicPath = "/v1/music/generations"
const MusicTasksPath = "/v1/music/tasks/"

// A missing index requests the result JSON; an explicit index selects stored audio.
func MusicTaskPath(path, query string) (id string, content bool, index int, ok bool) {
	id, ok = strings.CutPrefix(path, MusicTasksPath)
	if !ok {
		return "", false, -1, false
	}
	id, content = strings.CutSuffix(id, "/content")
	if !nodePattern.MatchString(id) {
		return "", false, -1, false
	}
	if query == "" {
		return id, content, -1, true
	}
	raw, found := strings.CutPrefix(query, "index=")
	n, err := strconv.Atoi(raw)
	if !found || !content || err != nil || n < 0 || n >= 8 || strconv.Itoa(n) != raw {
		return "", false, -1, false
	}
	return id, content, n, true
}
