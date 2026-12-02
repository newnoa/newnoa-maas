package network

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// ValidateGeminiMedia applies the published media capabilities to a Gemini request.
func ValidateGeminiMedia(raw []byte, images, audio, video bool) error {
	if !validGeminiJSON(raw) {
		return errors.New("Gemini generation requires unambiguous JSON")
	}
	type content struct {
		Parts []map[string]json.RawMessage `json:"parts"`
	}
	var request struct {
		Contents          []content `json:"contents"`
		SystemInstruction *content  `json:"systemInstruction"`
		SystemSnake       *content  `json:"system_instruction"`
	}
	if err := json.Unmarshal(raw, &request); err != nil || len(request.Contents) == 0 {
		return errors.New("Gemini generation requires valid contents")
	}
	contents := request.Contents
	if request.SystemInstruction != nil {
		contents = append(contents, *request.SystemInstruction)
	} else if request.SystemSnake != nil {
		contents = append(contents, *request.SystemSnake)
	}
	for _, turn := range contents {
		if len(turn.Parts) == 0 {
			return errors.New("Gemini content requires parts")
		}
		for _, part := range turn.Parts {
			if len(part) == 0 {
				return errors.New("Gemini content parts must be nonempty objects")
			}
			for _, field := range []string{"inlineData", "inline_data", "fileData", "file_data"} {
				value, present := part[field]
				if !present {
					continue
				}
				var media struct {
					Type      string `json:"mimeType"`
					SnakeType string `json:"mime_type"`
				}
				if err := json.Unmarshal(value, &media); err != nil || media.Type != "" && media.SnakeType != "" {
					return errors.New("Invalid Gemini media type")
				}
				kind, subtype, valid := strings.Cut(strings.ToLower(media.Type+media.SnakeType), "/")
				if !valid || subtype == "" || !(kind == "image" && images || kind == "audio" && audio || kind == "video" && video) {
					return errors.New("Media type is unavailable for this model")
				}
			}
		}
	}
	return nil
}

type geminiJSONScope uint8

const (
	geminiOther geminiJSONScope = iota
	geminiBody
	geminiTurn
	geminiPart
	geminiMedia
)

var canonicalGeminiKeys = map[geminiJSONScope]map[string]string{
	geminiBody:  {"contents": "contents", "systeminstruction": "systemInstruction", "system_instruction": "system_instruction", "model": "model"},
	geminiTurn:  {"parts": "parts"},
	geminiPart:  {"inlinedata": "inlineData", "inline_data": "inline_data", "filedata": "fileData", "file_data": "file_data"},
	geminiMedia: {"mimetype": "mimeType", "mime_type": "mime_type"},
}

func validGeminiJSON(raw []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') || !validGeminiContainer(decoder, first, geminiBody, 0) {
		return false
	}
	_, err = decoder.Token()
	return err == io.EOF
}

func validGeminiContainer(decoder *json.Decoder, start json.Token, scope geminiJSONScope, depth int) bool {
	if depth > 64 {
		return false
	}
	object, array := start == json.Delim('{'), start == json.Delim('[')
	if !object && !array {
		return true
	}
	var seen map[string]struct{}
	if object {
		seen = make(map[string]struct{})
	}
	for decoder.More() {
		next := scope
		if object {
			token, err := decoder.Token()
			key, ok := token.(string)
			if err != nil || !ok {
				return false
			}
			if canonical, reserved := canonicalGeminiKeys[scope][strings.ToLower(key)]; reserved && key != canonical {
				return false
			}
			unique := key
			next = geminiOther
			switch {
			case scope == geminiBody && key == "model":
				return false
			case scope == geminiBody && key == "contents":
				next = geminiTurn
			case scope == geminiBody && (key == "systemInstruction" || key == "system_instruction"):
				unique, next = "systemInstruction", geminiTurn
			case scope == geminiTurn && key == "parts":
				next = geminiPart
			case scope == geminiPart && canonicalGeminiKeys[scope][strings.ToLower(key)] != "":
				unique, next = "media", geminiMedia
			}
			if _, duplicate := seen[unique]; duplicate {
				return false
			}
			seen[unique] = struct{}{}
		}
		value, err := decoder.Token()
		if err != nil || !validGeminiContainer(decoder, value, next, depth+1) {
			return false
		}
	}
	_, err := decoder.Token()
	return err == nil
}
