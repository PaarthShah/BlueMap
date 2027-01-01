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

import com.flowpowered.math.vector.Vector2i;
import de.bluecolored.bluemap.core.world.ChunkConsumer;
import de.bluecolored.bluemap.core.world.Region;
import de.bluecolored.bluemap.core.world.mca.ChunkLoader;
import lombok.Getter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Base for regions that are stored in a single file, named like <code>r.[x].[z].[suffix]</code>
 */
@Getter
public abstract class FileRegion<T> implements Region<T> {

    private static final long FINGERPRINT_CACHE_MILLIS = 10_000;

    private final Path regionFile;
    private final ChunkLoader<T> chunkLoader;
    private final Vector2i regionPos;

    private transient long lastFingerprintUpdate;
    private transient long lastFingerprint;

    protected FileRegion(ChunkLoader<T> chunkLoader, Path regionFile) throws IllegalArgumentException {
        this.chunkLoader = chunkLoader;
        this.regionFile = regionFile;

        String[] filenameParts = regionFile.getFileName().toString().split("\\.");
        int rX = Integer.parseInt(filenameParts[1]);
        int rZ = Integer.parseInt(filenameParts[2]);

        this.regionPos = new Vector2i(rX, rZ);
    }

    @Override
    public T loadChunk(int chunkX, int chunkZ) throws IOException {
        if (isMissingOrEmpty()) return emptyChunk();

        try (FileChannel channel = FileChannel.open(regionFile, StandardOpenOption.READ)) {
            return loadChunk(channel, chunkX, chunkZ);
        } catch (IOException | RuntimeException ex) {
            throw new IOException("Exception trying to read chunk (%d,%d) from region '%s': %s".formatted(chunkX, chunkZ, regionFile, ex), ex);
        }
    }

    @Override
    public void iterateAllChunks(ChunkConsumer<T> consumer) throws IOException {
        if (isMissingOrEmpty()) return;

        try (FileChannel channel = FileChannel.open(regionFile, StandardOpenOption.READ)) {
            iterateAllChunks(channel, consumer);
        } catch (IOException | RuntimeException ex) {
            throw new IOException("Exception trying to iterate chunks in region '%s': %s".formatted(regionFile, ex), ex);
        }
    }

    @Override
    public long fingerprint() throws IOException {
        long now = System.currentTimeMillis();
        if (now - lastFingerprintUpdate > FINGERPRINT_CACHE_MILLIS) {
            lastFingerprint = updateFingerprint();
            lastFingerprintUpdate = now;
        }

        return lastFingerprint;
    }

    private long updateFingerprint() throws IOException {
        if (isMissingOrEmpty()) return 0;

        try (FileChannel channel = FileChannel.open(regionFile, StandardOpenOption.READ)) {
            return calculateFingerprint(channel);
        } catch (IOException | RuntimeException ex) {
            throw new IOException("Exception trying to fingerprint region '%s': %s".formatted(regionFile, ex), ex);
        }
    }

    @Override
    public T emptyChunk() {
        return chunkLoader.emptyChunk();
    }

    @Override
    public boolean exists() {
        return Files.exists(regionFile);
    }

    private boolean isMissingOrEmpty() throws IOException {
        return Files.notExists(regionFile) || Files.size(regionFile) == 0;
    }

    protected abstract T loadChunk(FileChannel channel, int chunkX, int chunkZ) throws IOException;

    protected abstract void iterateAllChunks(FileChannel channel, ChunkConsumer<T> consumer) throws IOException;

    /**
     * Reads the part of the file that contains the locations of all chunks
     */
    protected abstract ByteBuffer readHeader(FileChannel channel) throws IOException;

    /**
     * Calculates the {@link #fingerprint()}, by default that is a hash of the header
     */
    protected long calculateFingerprint(FileChannel channel) throws IOException {
        ByteBuffer header = readHeader(channel);
        long hash = 0;
        while (header.remaining() >= Long.BYTES)
            hash = 31 * hash + header.getLong();
        return hash;
    }

}
