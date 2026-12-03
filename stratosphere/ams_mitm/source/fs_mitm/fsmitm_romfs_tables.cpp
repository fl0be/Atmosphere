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
#include <stratosphere.hpp>
#include "fsmitm_romfs_tables.hpp"

namespace ams::mitm::fs::romfs {

    namespace {

        constinit bool g_nca_key_missing = false;

    }

    void SetNcaKeyMissing(bool missing) {
        g_nca_key_missing = missing;
    }

    bool IsNcaKeyMissing() {
        return g_nca_key_missing;
    }

    DynamicTableCache::DynamicTableCache(size_t sz, size_t max_cache_size) {
        m_cache_size = std::min(sz, max_cache_size);
        while (!TryAllocateTracked(m_cache, AllocationType_TableCache, m_cache_size)) {
            AMS_ABORT_UNLESS(m_cache_size > MinCacheSize);
            m_cache_size = std::max(util::AlignDown(m_cache_size / 2, sizeof(u32)), MinCacheSize);
        }
    }

    DynamicTableCache::~DynamicTableCache() {
        FreeTracked(AllocationType_TableCache, m_cache, m_cache_size);
    }

    BucketTable::BucketTable(size_t table_size) : m_buffer(AllocationType_TableCache, table_size) {
        std::fill_n(m_buffer.GetPointer(), this->GetBucketCount(), EmptyEntry);
    }

    template<typename Entry>
    TableReader<Entry>::TableReader(ams::fs::IStorage &s, size_t ofs, size_t sz) : DynamicTableCache(sz, MaxCacheSize), m_storage(s), m_offset(ofs), m_size(sz), m_window_idx{InvalidIndex, InvalidIndex}, m_last_window(1) {
        m_window_size = this->GetCacheSize();
        m_window_step = m_window_size;
        
        if (sz > this->GetCacheSize()) {
            m_window_size = util::AlignDown(this->GetCacheSize() / 2, alignof(Entry));
            m_window_step = m_window_size - CacheOverlap;
        }
    }

    template<typename Entry>
    const void *TableReader<Entry>::ReadWindow(size_t window, size_t idx) {
        if (IsNcaKeyMissing()) {
            return nullptr;
        }

        const size_t rel_ofs = idx * m_window_step;

        /* No valid index until the read succeeds. */
        m_window_idx[window] = InvalidIndex;

        /* Stop reading on a missing NCA key (the game may have been closed), abort on any other failure. */
        R_TRY_CATCH(m_storage.Read(m_offset + rel_ofs, this->GetWindow(window), std::min(m_size - rel_ofs, m_window_size))) {
            R_CATCH(ams::fs::ResultNcaExternalKeyNotFound) { SetNcaKeyMissing(true); return nullptr; }
        } R_END_TRY_CATCH_WITH_ABORT_UNLESS;

        m_window_idx[window] = idx;
        return this->GetWindow(window);
    }

    template<typename Entry>
    TableWriter<Entry>::TableWriter(::FsFile &f, size_t ofs, size_t sz) : DynamicTableCache(sz, MaxCacheSize), m_file(f), m_offset(ofs), m_size(sz), m_written(0), m_held(0) { /* ... */ }

    template<typename Entry>
    TableWriter<Entry>::~TableWriter() {
        this->Flush();
        AMS_ABORT_UNLESS(m_written == m_size);
    }

    template<typename Entry>
    void TableWriter<Entry>::Flush() {
        if (m_held > 0) {
            R_ABORT_UNLESS(fsFileWrite(std::addressof(m_file), m_offset + m_written, this->GetCache(), m_held, FsWriteOption_None));
            m_written += m_held;
            m_held     = 0;
        }
    }

    template class TableReader<DirectoryEntry>;
    template class TableReader<FileEntry>;
    template class TableWriter<DirectoryEntry>;
    template class TableWriter<FileEntry>;

}
