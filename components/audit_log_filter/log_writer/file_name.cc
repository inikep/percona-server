/* Copyright (c) 2023 Percona LLC and/or its affiliates. All rights reserved.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License as published by
   the Free Software Foundation; version 2 of the License.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
   GNU General Public License for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA  02110-1301  USA */

#include "components/audit_log_filter/log_writer/file_name.h"

#include <regex>

namespace audit_log_filter::log_writer {

namespace {
bool matches_extensions(std::string_view tail, std::string_view configured) {
  if (!tail.starts_with(configured)) return false;
  tail.remove_prefix(configured.size());
  if (tail.starts_with(".gz")) tail.remove_prefix(3);
  if (tail.empty()) return true;
  static const std::regex key(R"(\.\d{8}T\d{6}-\d+\.enc)");
  return std::regex_match(tail.begin(), tail.end(), key);
}
}  // namespace

bool FileName::is_unrotated_name(std::string_view name,
                                 std::string_view configured) {
  return matches_extensions(name, configured);
}

std::optional<LogFileTimestamp> FileName::archive_rotation(
    std::string_view name, std::string_view configured) {
  const auto dot = configured.find('.');
  const auto stem = configured.substr(0, dot);
  if (!name.starts_with(stem)) return {};
  name.remove_prefix(stem.size());
  if (!name.starts_with('.')) return {};
  name.remove_prefix(1);
  const auto end = name.find('.');
  const auto field = name.substr(0, end);
  static const std::regex rotation(R"(\d{8}T\d{6}(-\d+)?)");
  if (!std::regex_match(field.begin(), field.end(), rotation) ||
      !matches_extensions(name.substr(field.size()),
                          configured.substr(stem.size())))
    return {};
  LogFileTimestamp result{"log." + std::string(field)};
  if (!result.timestamp) return {};
  return result;
}

}  // namespace audit_log_filter::log_writer
