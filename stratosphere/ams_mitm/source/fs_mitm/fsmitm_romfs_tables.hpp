/*
 * Copyright (c) Atmosphère-NX
 *
 * This program is free software; you can redistribute it and/or modify it
 * under the terms and conditions of the GNU General Public License,
 * version 2, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License for
 * more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
#pragma once
#include <stratosphere.hpp>
#include "fsmitm_romfs_heap.hpp"
#include "fsmitm_romfs_format.hpp"

namespace ams::mitm::fs::romfs {

    void SetNcaKeyMissing(bool missing);
    bool IsNcaKeyMissing();

    class DynamicTableCache {
        NON_COPYABLE(DynamicTableCache);
        NON_MOVEABLE(DynamicTableCache);
        protected:
            static constexpr size_t MinCacheSize = 16_KB;
            static_assert(GetEntrySize<FileEntry>(ams::fs::EntryNameLengthMax) <= MinCacheSize);
        private:
            size_t m_cache_size;
            void *m_cache;
        protected:
            DynamicTableCache(size_t sz, size_t max_cache_size);
            ~DynamicTableCache();

            ALWAYS_INLINE size_t GetCacheSize() const { return m_cache_size; }
            ALWAYS_INLINE void *GetCache() const { return m_cache; }
    };

    class HashTableStorage : public DynamicTableCache {
        public:
            HashTableStorage(size_t sz) : DynamicTableCache(sz, 256_KB) { /* ... */ }

            ALWAYS_INLINE u32 *GetBuffer() { return reinterpret_cast<u32 *>(this->GetCache()); }
            ALWAYS_INLINE size_t GetBufferSize() const { return this->GetCacheSize(); }
    };

    template<typename Entry>
    class TableReader : public DynamicTableCache {
        NON_COPYABLE(TableReader);
        NON_MOVEABLE(TableReader);
        private:
            /* A bigger buffer means fewer fs calls but a higher mem peak, and may read more bytes in total. */
            static constexpr size_t MaxCacheSize = 256_KB;
            static_assert(MaxCacheSize >= MinCacheSize);

            static constexpr size_t CacheOverlap = 1_KB;
            static_assert(GetEntrySize<Entry>(ams::fs::EntryNameLengthMax) <= CacheOverlap);
            static_assert(CacheOverlap < MinCacheSize / 2);

            static constexpr size_t InvalidIndex = static_cast<size_t>(-1);
        private:
            ams::fs::IStorage &m_storage;
            size_t m_offset;
            size_t m_size;

            size_t m_window_size;
            size_t m_window_step;
            size_t m_window_idx[2];
            size_t m_last_window;
        private:
            ALWAYS_INLINE void *GetWindow(size_t window) const {
                return static_cast<u8 *>(this->GetCache()) + window * m_window_size;
            }

            const void *ReadWindow(size_t window, size_t idx);

            ALWAYS_INLINE const void *LoadWindow(size_t idx) {
                if (m_window_idx[m_last_window] != idx) {
                    m_last_window ^= 1;
                    if (m_window_idx[m_last_window] != idx) {
                        return this->ReadWindow(m_last_window, idx);
                    }
                }
                return this->GetWindow(m_last_window);
            }
        public:
            TableReader(ams::fs::IStorage &s, size_t ofs, size_t sz);

            const Entry *GetEntry(u32 entry_offset) {
                AMS_ABORT_UNLESS(entry_offset < m_size);

                const void * const window = this->LoadWindow(entry_offset / m_window_step);
                if (window == nullptr) {
                    return nullptr;
                }

                const size_t ofs = entry_offset % m_window_step;

                const size_t window_begin = entry_offset - ofs;
                const size_t read_end     = std::min(m_window_size, m_size - window_begin);
                AMS_ABORT_UNLESS(ofs + sizeof(Entry) <= read_end);

                const Entry *entry = reinterpret_cast<const Entry *>(reinterpret_cast<uintptr_t>(window) + ofs);
                AMS_ABORT_UNLESS(entry->name_size <= ams::fs::EntryNameLengthMax);
                AMS_ABORT_UNLESS(ofs + GetEntrySize<Entry>(entry->name_size) <= read_end);
                return entry;
            }
    };

    template<typename Entry>
    class TableWriter : public DynamicTableCache {
        NON_COPYABLE(TableWriter);
        NON_MOVEABLE(TableWriter);
        private:
            /* A bigger buffer means fewer fs calls but a higher mem peak. */
            static constexpr size_t MaxCacheSize = 256_KB;
            static_assert(MaxCacheSize >= MinCacheSize);
        private:
            ::FsFile &m_file;
            size_t m_offset;
            size_t m_size;
            size_t m_written;
            size_t m_held;
        private:
            void Flush();
        public:
            TableWriter(::FsFile &f, size_t ofs, size_t sz);
            ~TableWriter();

            Entry *AppendEntry(u32 name_len) {
                const size_t entry_size = GetEntrySize<Entry>(name_len);

                /* Check entry fits. */
                AMS_ABORT_UNLESS(m_written + m_held + entry_size <= m_size);

                if (m_held + entry_size > this->GetCacheSize()) {
                    this->Flush();
                }

                Entry * const entry = reinterpret_cast<Entry *>(static_cast<u8 *>(this->GetCache()) + m_held);
                m_held += entry_size;
                return entry;
            }
    };

    class BucketTable {
        NON_COPYABLE(BucketTable);
        NON_MOVEABLE(BucketTable);
        private:
            TrackedBuffer<u32> m_buffer;
        private:
            size_t GetBucketCount() const { return m_buffer.GetSize() / sizeof(u32); }
        public:
            explicit BucketTable(size_t table_size);

            const u32 *GetBuckets() const { return m_buffer.GetPointer(); }

            template<typename Entry>
            ALWAYS_INLINE void LinkEntry(Entry *entry, u32 entry_offset, u32 parent_offset, const char *name, size_t name_len) {
                u32 * const buckets = m_buffer.GetPointer();
                const u32 bucket = GetBucketIndex(parent_offset, name, name_len, this->GetBucketCount());
                entry->hash = buckets[bucket];
                buckets[bucket] = entry_offset;
            }
    };

    using DirectoryTableWriter = TableWriter<DirectoryEntry>;
    using FileTableWriter      = TableWriter<FileEntry>;

}
