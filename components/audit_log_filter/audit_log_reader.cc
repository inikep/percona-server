/* Copyright (c) 2022 Percona LLC and/or its affiliates. All rights reserved.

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

#include "components/audit_log_filter/audit_log_reader.h"

#include "components/audit_log_filter/audit_error_log.h"
#include "components/audit_log_filter/audit_keyring.h"
#include "components/audit_log_filter/audit_log_filter.h"
#include "components/audit_log_filter/audit_psi_info.h"
#include "components/audit_log_filter/json_reader/file_reader.h"
#include "components/audit_log_filter/log_writer/base.h"
#include "components/audit_log_filter/log_writer/file_name.h"

#include "rapidjson/document.h"
#include "rapidjson/reader.h"

#include <mysql/components/my_service.h>
#include <mysql/components/services/mysql_current_thread_reader.h>

#include "my_dbug.h"
#include "mysql/components/library_mysys/my_memory.h"

#include <scope_guard.h>
#include <algorithm>
#include <filesystem>
#include <functional>
#include <string>
#include <tuple>
#include <unordered_set>

namespace {

/**
  SAX parser handler for audit JSON logs.
  Saves "timestamp" field from the first encountered event, and stops parsing.
*/
class AuditJsonFirstTimestampHandler
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>,
                                          AuditJsonFirstTimestampHandler> {
 public:
  bool Default() {
    m_expect_timestamp = false;

    // We want to make sure the first parsed token is "open-array".
    // If we encounter something else first, we stop parsing.
    return m_array_open;
  }

  bool String(const char *str, rapidjson::SizeType length,
              [[maybe_unused]] bool copy) {
    if (m_expect_timestamp) {
      timestamp.assign(str, length);
      return false;
    }
    return Default();
  }

  bool StartObject() {
    ++m_depth;
    return Default();
  }

  bool Key(const char *str, rapidjson::SizeType length,
           [[maybe_unused]] bool copy) {
    // Depth 2 means we're in "[ { ...".
    m_expect_timestamp =
        m_depth == 2 && std::string_view(str, length) == "timestamp";
    return true;
  }

  bool EndObject([[maybe_unused]] rapidjson::SizeType memberCount) {
    --m_depth;
    return Default();
  }

  bool StartArray() {
    m_array_open = true;
    ++m_depth;
    return Default();
  }

  bool EndArray([[maybe_unused]] rapidjson::SizeType elementCount) {
    --m_depth;
    return Default();
  }

  std::string timestamp;

 private:
  int m_depth = 0;
  bool m_expect_timestamp = false;
  bool m_array_open = false;
};

}  // namespace

namespace audit_log_filter {

namespace {
std::shared_ptr<FileInfo> make_file_info(const std::string &name,
                                         bool is_current) {
  const bool encrypted = name.find(".enc") != std::string::npos;
  const auto options_id = audit_keyring::get_options_id_for_file_name(name);
  if (encrypted && options_id.empty()) return nullptr;
  auto info = std::make_shared<FileInfo>(name, options_id,
                                         name.find(".gz") != std::string::npos,
                                         encrypted, is_current);
  if (encrypted) {
    info->encryption_options =
        audit_keyring::get_encryption_options(options_id);
    if (!info->encryption_options) return nullptr;
  }
  return info;
}

std::shared_ptr<FileInfo> read_file_info(
    const std::string &name, bool current,
    json_reader::AuditJsonReadStream &stream,
    std::shared_ptr<json_reader::PinnedFile> pinned = {}) {
  auto info = make_file_info(name, current);
  if (!info || !stream.open(info.get(), std::move(pinned))) return nullptr;
  auto close_stream = create_scope_guard([&] { stream.close(); });
  rapidjson::Reader parser;
  AuditJsonFirstTimestampHandler handler;
  parser.Parse(stream, handler);
  if (stream.has_error()) return nullptr;
  info->first_timestamp = std::move(handler.timestamp);
  return info;
}

// Only completely parsed top-level records can have been returned to a reader.
class LastBookmarkHandler
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>,
                                          LastBookmarkHandler> {
 public:
  bool StartObject() {
    if (++depth == 1) {
      event = {};
      has_id = false;
    }
    return true;
  }
  bool EndObject(rapidjson::SizeType) {
    if (depth-- == 1 && has_id && !event.timestamp.empty() &&
        std::tie(event.timestamp, event.id) >
            std::tie(latest.timestamp, latest.id))
      latest = event;
    return true;
  }
  bool Key(const char *s, rapidjson::SizeType len, bool) {
    const std::string_view key(s, len);
    id_key = depth == 1 && key == "id";
    ts_key = depth == 1 && key == "timestamp";
    return true;
  }
  bool String(const char *s, rapidjson::SizeType len, bool) {
    if (ts_key) event.timestamp.assign(s, len);
    return true;
  }
  bool Uint(unsigned id) { return Uint64(id); }
  bool Uint64(uint64_t id) {
    if (id_key) {
      event.id = id;
      has_id = true;
    }
    return true;
  }
  LogBookmark latest{};

 private:
  int depth{0};
  bool ts_key{false}, id_key{false}, has_id{false};
  LogBookmark event{};
};
}  // namespace

std::optional<LogBookmark> AuditLogReader::recent_bookmark() {
  const auto now = std::chrono::floor<std::chrono::seconds>(
      std::chrono::system_clock::now());
  LogBookmark latest{};
  json_reader::AuditJsonReadStream stream;
  for (const auto &entry :
       std::filesystem::directory_iterator(SysVars::get_file_dir())) {
    const auto name = entry.path().filename().string();
    auto rotation =
        log_writer::FileName::archive_rotation(name, SysVars::get_file_name());
    if (!rotation || *rotation->timestamp < now || !entry.is_regular_file())
      continue;
    auto info = make_file_info(name, false);
    if (!info || !stream.init() || !stream.open(info.get())) continue;
    auto close_stream = create_scope_guard([&] { stream.close(); });
    LastBookmarkHandler file;
    rapidjson::Reader parser;
    parser.Parse(stream, file);
    if (std::tie(file.latest.timestamp, file.latest.id) >
        std::tie(latest.timestamp, latest.id))
      latest = std::move(file.latest);
  }
  if (latest.timestamp.empty()) return std::nullopt;
  return latest;
}

void AuditLogReader::set_files_to_read_list(
    AuditLogReaderContext *const reader_context) {
  if (reader_context == nullptr) {
    return;
  }

  for (auto item = m_timestamp_to_file_map.cbegin();
       item != m_timestamp_to_file_map.cend(); ++item) {
    auto next_item = std::next(item);
    bool is_last_item = next_item == m_timestamp_to_file_map.cend();

    // The current log has no first timestamp while it has no records, its
    // records are later than all others
    if (is_last_item || next_item->second->first_timestamp.empty() ||
        reader_context->next_event_bookmark.timestamp <=
            next_item->second->first_timestamp) {
      const auto &file_info = item->second;

      if (file_info->is_encrypted && file_info->encryption_options == nullptr) {
        continue;
      }

      reader_context->files_to_read.push_back(file_info);
    }
  }
}

void AuditLogReader::reset() noexcept { ++m_requested_files_version; }

void AuditLogReader::reset_before_rotation() noexcept {
  ++m_rotation_count;
  reset();
}

void AuditLogReader::reset_after_rotation() noexcept {
  ++m_rotation_count;
  reset();
}

bool AuditLogReader::init() noexcept try {
  DBUG_EXECUTE_IF("audit_log_filter_reader_alloc_failure",
                  { throw std::bad_alloc(); });
  if (SysVars::get_format_type() != AuditLogFormatType::Json &&
      SysVars::get_format_type() != AuditLogFormatType::Jsonl)
    return true;
  std::unique_lock lock(m_reader_mutex);
  auto writer_lock = m_writer.lock_file_snapshot();
  const uint64_t requested_files_version = m_requested_files_version;
  const bool reload = requested_files_version != m_loaded_files_version;
  const uint64_t rotation_count = m_rotation_count;
  if (rotation_count % 2 != 0) return false;
  if (!reload && m_current_log_has_timestamp) return true;
  const auto current_log = m_writer.get_current_log(writer_lock);
  const auto &current_name = current_log.name;
  if (!reload && current_log.empty && m_current_log_empty && m_current_handle)
    return true;

  const auto &dir = SysVars::get_file_dir();
  std::error_code ec;
  std::unordered_set<std::string> names;
  if (reload) {
    DBUG_EXECUTE_IF("audit_log_filter_fail_directory_scan", { return false; });
    std::filesystem::directory_iterator it{dir, ec};
    for (; !ec && it != std::filesystem::directory_iterator{};
         it.increment(ec)) {
      if (it->is_regular_file(ec)) names.insert(it->path().filename().string());
      if (ec == std::errc::no_such_file_or_directory) ec.clear();
      if (ec) return false;
    }
    if (ec) return false;
  }
  // Take an independent read handle to this generation before the writer
  // can rename it. No archive parsing or key derivation needs the writer lock.
  const auto current_path = std::filesystem::path{dir} / current_name;
  std::shared_ptr<json_reader::PinnedFile> pinned;
  if (!current_name.empty() &&
      (reload ? names.contains(current_name)
              : std::filesystem::is_regular_file(current_path, ec))) {
    pinned = std::make_shared<json_reader::PinnedFile>(current_path.string());
    if (pinned->fd < 0) return false;
  }
  writer_lock.unlock();
  json_reader::AuditJsonReadStream stream;
  if (!stream.init()) return false;
  if (!reload) {
    DBUG_EXECUTE_IF("audit_log_filter_fail_current_probe", { return false; });
    if (pinned) {
      auto info = current_log.empty
                      ? make_file_info(current_name, true)
                      : read_file_info(current_name, true, stream, pinned);
      if (!info) return false;
      m_current_log_has_timestamp = !info->first_timestamp.empty();
      m_timestamp_to_file_map[{LogFileTimestamp{}, current_name}] =
          std::move(info);
      m_current_handle = std::move(pinned);
      m_current_log_empty = current_log.empty;
    }
    return true;
  }
  DBUG_EXECUTE_IF("audit_log_filter_rotate_during_reader_init", {
    get_audit_log_filter_instance()->on_audit_log_rotate_requested();
  });
  DBUG_EXECUTE_IF("audit_log_filter_reset_during_reader_init", { reset(); });
  std::erase_if(m_archives, [&](const auto &entry) {
    return !names.contains(entry.first);
  });
  decltype(m_timestamp_to_file_map) files;
  const bool syslog =
      SysVars::get_handler_type() == AuditLogHandlerType::Syslog;
  bool current_ready = syslog;
  const auto &configured = SysVars::get_file_name();
  for (const auto &name : names) {
    const bool current =
        syslog ? log_writer::FileName::is_unrotated_name(name, configured)
               : name == current_name;
    auto rotation =
        current ? std::optional{LogFileTimestamp{}}
                : log_writer::FileName::archive_rotation(name, configured);
    if (!rotation) continue;
    std::shared_ptr<FileInfo> info;
    if (current) {
      info = current_log.empty && name == current_name
                 ? make_file_info(name, true)
                 : read_file_info(name, true, stream,
                                  name == current_name ? pinned : nullptr);
      if (!info) continue;
      current_ready |= !info->first_timestamp.empty();
    } else {
      auto cached = m_archives.find(name);
      if (cached != m_archives.end()) {
        info = cached->second;
      } else {
        info = read_file_info(name, false, stream);
        if (!info) continue;
        m_archives.emplace(name, info);
      }
      if (info->first_timestamp.empty()) continue;
    }
    files.emplace(std::make_pair(*rotation, name), std::move(info));
  }
  m_timestamp_to_file_map.swap(files);
  m_current_handle = std::move(pinned);
  m_current_log_empty = current_log.empty;
  m_current_log_has_timestamp = current_ready;
  m_loaded_files_version = requested_files_version;
  m_loaded_rotation_count = rotation_count;
  return true;
} catch (...) {
  return false;
}

bool AuditLogReader::read(AuditLogReaderContext *reader_context) noexcept try {
  std::shared_lock lock(m_reader_mutex);

  const bool skip_empty =
      std::exchange(reader_context->skip_empty_current, false);
  auto pinned = std::move(reader_context->first_batch_file);
  reader_context->is_batch_end = false;
  reader_context->audit_json_handler->iterative_parse_init();

  while (!reader_context->is_batch_end) {
    if (reader_context->current_file == nullptr) {
      if (reader_context->files_to_read.empty()) {
        reader_context->is_session_end = true;
        reader_context->audit_json_handler->iterative_parse_close(true);
        return true;
      }

      reader_context->current_file = reader_context->files_to_read.front();
      reader_context->files_to_read.pop_front();
      if (skip_empty && reader_context->current_file->first_timestamp.empty()) {
        reader_context->current_file.reset();
        continue;
      }

      DBUG_EXECUTE_IF("audit_log_filter_rotate_before_reader_open", {
        if (reader_context->current_file->is_current) {
          DBUG_SET("-d,audit_log_filter_rotate_before_reader_open");
          get_audit_log_filter_instance()->on_audit_log_rotate_requested();
        }
      });

      if (!reader_context->audit_json_read_stream->open(
              reader_context->current_file.get(),
              reader_context->current_file->is_current ? pinned : nullptr)) {
        return false;
      }

      // A rotation since the file list was read moved the records of the
      // current log to a file which is not in the list, and the file under
      // the current log name has only later records. The rotation count is
      // checked after the open: a rotation which starts later renames the
      // opened file, which keeps the records.
      if (!pinned && reader_context->current_file->is_current &&
          reader_context->rotation_count != m_rotation_count) {
        return false;
      }

      if (reader_context->reader == nullptr) {
        reader_context->reader = std::make_unique<rapidjson::Reader>();
      }

      reader_context->reader->IterativeParseInit();
    } else if (reader_context->reader == nullptr) {
      /*
        If the previous call to read() failed to open the file (returned false),
        current_file would be set but the reader not initialized.
      */
      reader_context->reader = std::make_unique<rapidjson::Reader>();
      reader_context->reader->IterativeParseInit();
    }

    while (!reader_context->reader->IterativeParseComplete()) {
      reader_context->reader->IterativeParseNext<rapidjson::kParseDefaultFlags>(
          *reader_context->audit_json_read_stream,
          *reader_context->audit_json_handler);

      if (reader_context->audit_json_read_stream->has_error()) {
        return false;
      }

      // We don't want reading to fail because of EOF during parsing.
      // This would break reading of currently open log file, as its
      // top-level array isn't closed yet.
      if (reader_context->audit_json_read_stream->check_eof_reached()) {
        break;
      }

      if (reader_context->reader->HasParseError()) {
        return false;
      }

      if (reader_context->is_batch_end) {
        break;
      }
    }

    if (reader_context->audit_json_read_stream->check_eof_reached()) {
      reader_context->audit_json_read_stream->close();
      reader_context->current_file = nullptr;
    }
  }

  reader_context->audit_json_handler->iterative_parse_close(false);

  return true;
} catch (...) {
  // The UDF reports a read error and disposes of this session. In particular,
  // allocation failure while growing for a large event must not terminate
  // mysqld or leave a partially returned record.
  return false;
}

AuditLogReaderContext *AuditLogReader::init_reader_session(
    MYSQL_THD thd, const AuditLogReaderArgs *reader_args) noexcept try {
  if ((m_requested_files_version != m_loaded_files_version ||
       !m_current_log_has_timestamp) &&
      !init()) {
    return nullptr;
  }

  std::shared_lock lock(m_reader_mutex);
  auto reader_context = std::make_unique<AuditLogReaderContext>();

  reader_context->next_event_bookmark.timestamp = reader_args->timestamp;
  reader_context->next_event_bookmark.id = reader_args->id;
  reader_context->rotation_count = m_loaded_rotation_count;
  reader_context->skip_empty_current = m_current_log_empty;
  reader_context->first_batch_file = m_current_handle;
  set_files_to_read_list(reader_context.get());

  auto read_buff_size = SysVars::get_read_buffer_size(thd);
  auto read_buff = std::unique_ptr<char, std::function<void(char *)>>(
      static_cast<char *>(my_malloc(key_memory_audit_log_filter_read_buffer,
                                    read_buff_size, MY_ZEROFILL)),
      [](char *buff) { my_free(buff); });

  if (read_buff == nullptr) {
    return nullptr;
  }

  auto json_handler = std::make_unique<json_reader::AuditJsonHandler>(
      reader_context.get(), std::move(read_buff), read_buff_size);
  auto json_reader_stream =
      std::make_unique<json_reader::AuditJsonReadStream>();

  if (!json_reader_stream->init()) {
    return nullptr;
  }

  reader_context->audit_json_handler.swap(json_handler);
  reader_context->audit_json_read_stream.swap(json_reader_stream);

  return reader_context.release();
} catch (...) {
  return nullptr;
}

void AuditLogReader::close_reader_session(AuditLogReaderContext *reader_context
                                          [[maybe_unused]]) noexcept {}

}  // namespace audit_log_filter
