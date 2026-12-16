#pragma once
#include <string>
#include <vector>
#include <sstream>
#include <algorithm>
#include <random>
#include <iomanip>

namespace AuxHandler {

    // Internal helper function to sanitize a single path segment (equivalent to the sanitize-filename library)
    inline std::string sanitize_segment(const std::string& segment) {
        std::string result = segment;
        
        // 1. Remove characters forbidden in filenames: / \ ? * : | < > "
        result.erase(std::remove_if(result.begin(), result.end(), [](unsigned char c) {
            return c == '/' || c == '\\' || c == '?' || c == '*' || 
                   c == ':' || c == '|' || c == '<' || c == '>' || c == '"';
        }), result.end());

        // 2. Convert to lowercase (equivalent to .toLowerCase())
        std::transform(result.begin(), result.end(), result.begin(), [](unsigned char c) {
            return std::tolower(c);
        });

        // 3. Replace one or more whitespace characters with a single hyphen (equivalent to .replace(/\s+/g, '-'))
        std::string space_cleaned;
        bool in_space = false;
        for (char c : result) {
            if (std::isspace(static_cast<unsigned char>(c))) {
                if (!in_space) {
                    space_cleaned += '-';
                    in_space = true;
                }
            } else {
                space_cleaned += c;
                in_space = false;
            }
        }
        return space_cleaned;
    }

    // Sanitizes an input string into a clean relative path
    inline std::string sanitize_to_path(const std::string& input) {
        if (input.empty()) return "";

        // Step 1: Replace backslashes with forward slashes
        std::string path_str = input;
        std::replace(path_str.begin(), path_str.end(), '\\', '/');

        // Steps 2 & 3: Split by forward slashes (automatically collapses consecutive slashes
        // and ignores leading/trailing empty segments — equivalent to trimming and split('/'))
        std::vector<std::string> segments;
        std::stringstream ss(path_str);
        std::string item;
        
        while (std::getline(ss, item, '/')) {
            if (!item.empty()) {
                // Step 4: Sanitize each individual segment
                std::string sanitized = sanitize_segment(item);
                if (!sanitized.empty()) {
                    segments.push_back(sanitized);
                }
            }
        }

        // Join the sanitized segments back together with '/' (equivalent to .join('/'))
        std::string final_path;
        for (size_t i = 0; i < segments.size(); ++i) {
            final_path += segments[i];
            if (i != segments.size() - 1) {
                final_path += '/';
            }
        }
        return final_path;
    }

    // UUID v4 generator (RFC 4122)
    inline std::string generate_uuid() {
        static std::random_device rd;
        static std::mt19937 gen(rd());
        static std::uniform_int_distribution<> dis(0, 15);
        static std::uniform_int_distribution<> dis2(8, 11);

        std::stringstream ss;
        ss << std::hex;
        for (int i = 0; i < 8; i++) ss << dis(gen);
        ss << "-";
        for (int i = 0; i < 4; i++) ss << dis(gen);
        ss << "-4"; // version 4
        for (int i = 0; i < 3; i++) ss << dis(gen);
        ss << "-";
        ss << dis2(gen);
        for (int i = 0; i < 3; i++) ss << dis(gen);
        ss << "-";
        for (int i = 0; i < 12; i++) ss << dis(gen);
        return ss.str();
    }
}
