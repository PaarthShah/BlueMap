/*
 * This file is part of BlueMap, licensed under the MIT License (MIT).
 *
 * Copyright (c) Blue (Lukas Rieger) <https://bluecolored.de>
 * Copyright (c) contributors
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package de.bluecolored.bluemap.core.world.mca.region;

import de.bluecolored.bluemap.core.storage.compression.Compression;
import de.bluecolored.bluemap.core.world.ChunkConsumer;
import de.bluecolored.bluemap.core.world.mca.ChunkLoader;
import de.bluecolored.bluemap.core.world.mca.MCAUtil;
import io.airlift.compress.zstd.ZstdDecompressor;
import net.jpountz.xxhash.XXHash64;
import net.jpountz.xxhash.XXHashFactory;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;

/**
 * The region-format of the <a href="https://pumpkinmc.org/">Pumpkin</a> server-software.
 * @see <a href="https://github.com/Pumpkin-MC/pump-spec/blob/master/SPEC.md">PUMP Format Specification</a>
 */
public class PumpRegion<T> extends FileRegion<T> {

    public static final String FILE_SUFFIX = ".pump";
    public static final Pattern FILE_PATTERN = Pattern.compile("^r\\.(-?\\d+)\\.(-?\\d+)\\.pump$");

    private static final long SIGNATURE = 0x50554D50_00000001L; // "PUMP" + container-version 1

    private static final int CHUNK_COUNT = 32 * 32;
    private static final int SECTOR_SIZE = 256;
    private static final int HEADER_SECTORS = 33; // superblock + location-table
    private static final int HEADER_SIZE = HEADER_SECTORS * SECTOR_SIZE;
    private static final int FRAME_HEADER_SIZE = Integer.BYTES + Long.BYTES;
    private static final int MAX_CHUNK_SIZE = 64 * 1024 * 1024;

    private static final XXHash64 XX_HASH = XXHashFactory.fastestJavaInstance().hash64();

    public PumpRegion(ChunkLoader<T> chunkLoader, Path regionFile) throws IllegalArgumentException {
        super(chunkLoader, regionFile);
    }

    @Override
    protected T loadChunk(FileChannel channel, int chunkX, int chunkZ) throws IOException {
        ByteBuffer header = readHeader(channel);
        int index = (chunkZ & 0b11111) << 5 | (chunkX & 0b11111);
        if (!hasChunk(header, index)) return emptyChunk();
        return loadChunk(readFrame(channel, header, index, false), new ZstdDecompressor());
    }

    @Override
    protected void iterateAllChunks(FileChannel channel, ChunkConsumer<T> consumer) throws IOException {
        int chunkStartX = getRegionPos().getX() * 32;
        int chunkStartZ = getRegionPos().getY() * 32;

        ByteBuffer header = readHeader(channel);
        ZstdDecompressor decompressor = new ZstdDecompressor();

        for (int index = 0; index < CHUNK_COUNT; index++) {
            if (!hasChunk(header, index)) continue;

            int chunkX = chunkStartX + (index & 0b11111);
            int chunkZ = chunkStartZ + (index >> 5);

            try {
                if (consumer.filter(chunkX, chunkZ, readChunkHash(readFrame(channel, header, index, true))))
                    consumer.accept(chunkX, chunkZ, loadChunk(readFrame(channel, header, index, false), decompressor));
            } catch (IOException ex) {
                consumer.fail(chunkX, chunkZ, ex);
            } catch (Exception ex) {
                consumer.fail(chunkX, chunkZ, new IOException(ex));
            }
        }
    }

    @Override
    protected ByteBuffer readHeader(FileChannel channel) throws IOException {
        ByteBuffer header = read(channel, 0, HEADER_SIZE);
        if (header.getLong(0) != SIGNATURE)
            throw new IOException("Not a pump-file, or an unsupported version of the pump-format");
        return header;
    }

    @Override
    protected long calculateFingerprint(FileChannel channel) throws IOException {
        // sectors get reused, so the header alone might look the same after a change
        return 31 * super.calculateFingerprint(channel) + Files.getLastModifiedTime(getRegionFile()).toMillis();
    }

    private T loadChunk(ByteBuffer frame, ZstdDecompressor decompressor) throws IOException {
        int chunkSize = frame.getInt();
        long checksum = frame.getLong();
        if (chunkSize < 0 || chunkSize > MAX_CHUNK_SIZE)
            throw new IOException("Invalid uncompressed chunk-size: " + Integer.toUnsignedString(chunkSize));

        byte[] data = new byte[chunkSize];
        int size = decompressor.decompress(
                frame.array(), frame.position(), frame.remaining(),
                data, 0, chunkSize
        );

        // also fails if the server replaced the chunk while we were reading it
        if (size != chunkSize || XX_HASH.hash(data, 0, chunkSize, 0) != checksum)
            throw new IOException("Chunk-data does not match its checksum");

        // entity-chunks are stored as nbt, where the root-tag might not have a name
        data = MCAUtil.ensureNamedRoot(data);
        return getChunkLoader().load(data, 0, data.length, Compression.NONE);
    }

    /**
     * There are no chunk-timestamps in this format, but since they are only used to detect changes,
     * (a part of) the checksum of the chunk-data does the job as well.
     */
    private static int readChunkHash(ByteBuffer frameHeader) {
        int hash = (int) frameHeader.getLong(Integer.BYTES);
        return hash != 0 ? hash : 1; // 0 is used for chunks that don't exist
    }

    private static boolean hasChunk(ByteBuffer header, int index) {
        return header.getLong(SECTOR_SIZE + index * Long.BYTES) != 0;
    }

    private static ByteBuffer readFrame(FileChannel channel, ByteBuffer header, int index, boolean headerOnly) throws IOException {
        int entry = SECTOR_SIZE + index * Long.BYTES;
        long sector = Integer.toUnsignedLong(header.getInt(entry));
        long length = Integer.toUnsignedLong(header.getInt(entry + Integer.BYTES));
        long position = sector * SECTOR_SIZE;
        if (sector < HEADER_SECTORS || length <= FRAME_HEADER_SIZE || length > Integer.MAX_VALUE || position + length > channel.size())
            throw new IOException("Invalid chunk-location (sector: %d, length: %d)".formatted(sector, length));
        return read(channel, position, headerOnly ? FRAME_HEADER_SIZE : (int) length);
    }

    private static ByteBuffer read(FileChannel channel, long position, int length) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        while (buffer.hasRemaining()) {
            if (channel.read(buffer, position + buffer.position()) < 0)
                throw new EOFException("Unexpected end of region-file");
        }
        return buffer.flip();
    }

    public static String getRegionFileName(int regionX, int regionZ) {
        return "r." + regionX + "." + regionZ + FILE_SUFFIX;
    }

}
