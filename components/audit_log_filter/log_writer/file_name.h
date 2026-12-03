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

#ifndef AUDIT_LOG_FILTER_LOG_WRITER_FILE_NAME_H_INCLUDED
#define AUDIT_LOG_FILTER_LOG_WRITER_FILE_NAME_H_INCLUDED

#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include "components/audit_log_filter/log_file_timestamp.h"

namespace audit_log_filter::log_writer {

struct FileName {
  // Parse the rotation field inserted into this configured basename, allowing
  // the compression and encryption suffixes added by the writer.
  static std::optional<LogFileTimestamp> archive_rotation(
      std::string_view name, std::string_view configured);
  static bool is_unrotated_name(std::string_view name,
                                std::string_view configured);
};

}  // namespace audit_log_filter::log_writer

#endif  // AUDIT_LOG_FILTER_LOG_WRITER_FILE_NAME_H_INCLUDED
