package geminiprotocol

import (
	"encoding/json"
	"strconv"
	"strings"
)

func generationConfig(out object, value any, protocol string, stream bool) error {
	if value == nil {
		return nil
	}
	settings := asObject(value)
	if settings == nil {
		return ErrMalformed
	}
	var mime string
	var schema object
	for field, value := range settings {
		switch field {
		case "maxOutputTokens":
			if n, ok := positiveInt(value); !ok || n > 2_000_000 {
				return ErrMalformed
			}
			switch protocol {
			case ChatCompletions:
				out["max_completion_tokens"] = value
			case Responses:
				out["max_output_tokens"] = value
			case Messages:
				out["max_tokens"] = value
			}
		case "temperature", "topP":
			number, ok := value.(json.Number)
			if !ok {
				return ErrMalformed
			}
			n, err := number.Float64()
			limit, name := float64(1), "top_p"
			if field == "temperature" {
				name = "temperature"
				if protocol != Messages {
					limit = 2
				}
			}
			if err != nil || n < 0 || n > limit {
				return ErrMalformed
			}
			out[name] = value
		case "topK":
			if protocol != Messages {
				return unsupported("topK")
			}
			if _, ok := positiveInt(value); !ok {
				return ErrMalformed
			}
			out["top_k"] = value
		case "candidateCount":
			n, ok := positiveInt(value)
			if !ok || n > 8 {
				return ErrMalformed
			}
			if n > 1 {
				if protocol != ChatCompletions {
					return unsupported("multiple candidates")
				}
				out["n"] = value
			}
		case "stopSequences":
			if protocol == Responses {
				return unsupported("stopSequences")
			}
			values, ok := value.([]any)
			if !ok || len(values) > 5 || protocol == ChatCompletions && len(values) > 4 {
				return ErrMalformed
			}
			for _, v := range values {
				if asString(v) == "" {
					return ErrMalformed
				}
			}
			if protocol == Messages {
				out["stop_sequences"] = values
			} else if len(values) > 0 {
				out["stop"] = values
			}
		case "seed", "frequencyPenalty", "presencePenalty":
			if protocol != ChatCompletions {
				return unsupported(field)
			}
			number, ok := value.(json.Number)
			if !ok {
				return ErrMalformed
			}
			if field == "seed" {
				if _, err := number.Int64(); err != nil {
					return ErrMalformed
				}
				out["seed"] = value
			} else {
				n, err := number.Float64()
				if err != nil || n < -2 || n > 2 {
					return ErrMalformed
				}
				name := "frequency_penalty"
				if field == "presencePenalty" {
					name = "presence_penalty"
				}
				out[name] = value
			}
		case "responseMimeType":
			mime = asString(value)
			if mime != "text/plain" && mime != "application/json" {
				return unsupported("response MIME type")
			}
		case "responseSchema", "responseJsonSchema":
			if schema != nil || asObject(value) == nil {
				return ErrMalformed
			}
			schema = normalizedSchema(asObject(value))
		case "responseModalities":
			modalities := asArray(value)
			if len(modalities) != 1 || modalities[0] != "TEXT" {
				return unsupported("response modality")
			}
		case "thinkingConfig":
			if err := applyThinking(out, value, protocol); err != nil {
				return err
			}
		case "enableEnhancedCivicAnswers", "enableAffectiveDialog":
			if value != false {
				return unsupported(field)
			}
		default:
			return unsupported("generation configuration field")
		}
	}
	if schema != nil && mime != "application/json" {
		return ErrMalformed
	}
	if mime == "application/json" {
		format := object{"type": "json_object"}
		if schema != nil {
			format = object{"type": "json_schema", "name": "gemini_response", "schema": schema}
		}
		switch protocol {
		case ChatCompletions:
			if schema != nil {
				format = object{"type": "json_schema", "json_schema": object{"name": "gemini_response", "schema": schema}}
			}
			out["response_format"] = format
		case Responses:
			out["text"] = object{"format": format}
		case Messages:
			if schema == nil || stream {
				return unsupported("structured output")
			}
			output := asObject(out["output_config"])
			if output == nil {
				output = object{}
			}
			output["format"] = object{"type": "json_schema", "schema": schema}
			out["output_config"] = output
		}
	}
	return nil
}

func positiveInt(value any) (int64, bool) {
	n, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseInt(string(n), 10, 64)
	return v, err == nil && v > 0
}

func applyThinking(out object, value any, protocol string) error {
	settings := asObject(value)
	if settings == nil {
		return ErrMalformed
	}
	for field := range settings {
		switch field {
		case "includeThoughts":
			if _, ok := settings[field].(bool); !ok {
				return ErrMalformed
			}
		case "thinkingLevel", "thinkingBudget":
		default:
			return unsupported("thinking configuration field")
		}
	}
	level := strings.ToLower(asString(settings["thinkingLevel"]))
	if settings["thinkingLevel"] != nil && level == "" {
		return ErrMalformed
	}
	switch level {
	case "", "minimal", "low", "medium", "high":
	default:
		return unsupported("thinking level")
	}
	if budget, exists := settings["thinkingBudget"]; exists {
		n, ok := budget.(json.Number)
		if !ok || level != "" {
			return ErrMalformed
		}
		count, err := n.Int64()
		if err != nil || count < -1 || count > 2_000_000 {
			return ErrMalformed
		}
		switch {
		case count == -1:
			// Let the authorized upstream decide its dynamic reasoning budget.
		case count == 0:
			if protocol == Messages {
				out["thinking"] = object{"type": "disabled"}
			} else {
				level = "none"
			}
		case protocol == Messages && count >= 1024:
			out["thinking"] = object{"type": "enabled", "budget_tokens": count}
		default:
			return unsupported("fixed thinking budget")
		}
	}
	if level == "" {
		return nil
	}
	switch protocol {
	case ChatCompletions:
		out["reasoning_effort"] = level
	case Responses:
		out["reasoning"] = object{"effort": level}
	case Messages:
		if level == "minimal" {
			return unsupported("minimal thinking level")
		}
		out["thinking"] = object{"type": "adaptive"}
		settings := asObject(out["output_config"])
		if settings == nil {
			settings = object{}
		}
		settings["effort"] = level
		out["output_config"] = settings
	}
	return nil
}

func addTools(out object, value any, protocol string) error {
	if value == nil {
		return nil
	}
	groups, ok := value.([]any)
	if !ok {
		return ErrMalformed
	}
	tools, seen := []any{}, map[string]bool{}
	for _, group := range groups {
		group := asObject(group)
		items, ok := group["functionDeclarations"].([]any)
		if !ok || len(group) != 1 {
			return unsupported("tool type")
		}
		for _, item := range items {
			function := asObject(item)
			name := asString(function["name"])
			// These three destinations use this common function-name alphabet.
			if !toolName.MatchString(name) || strings.ContainsAny(name, ".:") || seen[name] {
				return unsupported("tool name")
			}
			seen[name] = true
			converted := object{"name": name}
			var parameters object
			for field, v := range function {
				switch field {
				case "name":
				case "description":
					if _, ok := v.(string); !ok {
						return ErrMalformed
					}
					converted["description"] = v
				case "parameters", "parametersJsonSchema":
					if parameters != nil || asObject(v) == nil {
						return ErrMalformed
					}
					parameters = normalizedSchema(asObject(v))
				case "response", "responseJsonSchema":
					if asObject(v) == nil {
						return ErrMalformed
					}
					// These are advisory declarations, not tool result payloads.
				default:
					return unsupported("function declaration field")
				}
			}
			if parameters == nil {
				parameters = object{"type": "object", "properties": object{}}
			}
			switch protocol {
			case ChatCompletions:
				converted["parameters"] = parameters
				converted = object{"type": "function", "function": converted}
			case Responses:
				converted["parameters"], converted["type"], converted["strict"] = parameters, "function", false
			case Messages:
				converted["input_schema"] = parameters
			}
			tools = append(tools, converted)
		}
	}
	if len(tools) > 0 {
		out["tools"] = tools
	}
	return nil
}

func normalizedSchema(in object) object {
	out := object{}
	for k, v := range in {
		switch k {
		case "propertyOrdering":
			continue
		case "type":
			if name, ok := v.(string); ok {
				v = strings.ToLower(name)
			}
		case "properties", "$defs", "definitions":
			if values := asObject(v); values != nil {
				next := object{}
				for name, field := range values {
					if schema := asObject(field); schema != nil {
						field = normalizedSchema(schema)
					}
					next[name] = field
				}
				v = next
			}
		case "items", "additionalProperties", "not":
			if child := asObject(v); child != nil {
				v = normalizedSchema(child)
			}
		case "anyOf", "allOf", "oneOf", "prefixItems":
			if list := asArray(v); list != nil {
				next := make([]any, 0, len(list))
				for _, item := range list {
					if child := asObject(item); child != nil {
						item = normalizedSchema(child)
					}
					next = append(next, item)
				}
				v = next
			}
		}
		out[k] = v
	}
	if out["nullable"] == true {
		if kind, ok := out["type"].(string); ok {
			out["type"] = []string{kind, "null"}
			delete(out, "nullable")
		}
	}
	return out
}

func toolChoice(out object, value any, protocol string) error {
	if value == nil {
		return nil
	}
	config := asObject(value)
	fn := asObject(config["functionCallingConfig"])
	if fn == nil || len(config) != 1 {
		return unsupported("tool configuration")
	}
	for field := range fn {
		if field != "mode" && field != "allowedFunctionNames" {
			return unsupported("function calling field")
		}
	}
	mode := asString(fn["mode"])
	if mode == "" && fn["mode"] == nil {
		mode = "MODE_UNSPECIFIED"
	}
	allowed := asArray(fn["allowedFunctionNames"])
	if fn["allowedFunctionNames"] != nil && allowed == nil {
		return ErrMalformed
	}
	if len(allowed) > 0 && mode != "ANY" && mode != "VALIDATED" {
		return unsupported("restricted function calling mode")
	}
	if len(allowed) > 0 {
		var selected []any
		unique := map[string]bool{}
		for _, name := range allowed {
			value := asString(name)
			if value == "" || unique[value] {
				return ErrMalformed
			}
			unique[value] = true
			found := false
			for _, tool := range asArray(out["tools"]) {
				item := asObject(tool)
				if protocol == ChatCompletions {
					item = asObject(item["function"])
				}
				if item["name"] == value {
					selected = append(selected, tool)
					found = true
					break
				}
			}
			if !found {
				return ErrMalformed
			}
		}
		out["tools"] = selected
	}
	switch mode {
	case "MODE_UNSPECIFIED", "AUTO", "VALIDATED":
		if protocol == Messages && len(asArray(out["tools"])) > 0 {
			out["tool_choice"] = object{"type": "auto"}
		}
	case "NONE":
		delete(out, "tools")
	case "ANY":
		if len(asArray(out["tools"])) == 0 {
			return ErrMalformed
		}
		if protocol == Messages {
			out["tool_choice"] = object{"type": "any"}
		} else {
			out["tool_choice"] = "required"
		}
	default:
		return unsupported("function calling mode")
	}
	return nil
}
