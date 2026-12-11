/*
 * Based on HyperLogLogPlus.java from stream-lib
 *
 * Copyright (C) 2011 Clearspring Technologies, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.util.collection;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.SortedMap;
import java.util.TreeMap;

import com.google.common.annotations.VisibleForTesting;

import org.apache.spark.annotation.Private;

/**
 * HyperLogLog++ cardinality estimator, as described in "HyperLogLog in Practice: Algorithmic
 * Engineering of a State of The Art Cardinality Estimation Algorithm" (Heule et al., 2013).
 * <p>
 * This is a port of {@code com.clearspring.analytics.stream.cardinality.HyperLogLogPlus} from
 * stream-lib 2.9.8, cut down to what Spark uses. It hashes values the same way and returns the
 * same estimates.
 * <p>
 * With {@code sp > 0}, the estimator starts in the sparse mode, which keeps an exact set of
 * encoded hashes with precision {@code sp}, and switches to the normal mode, a plain HyperLogLog
 * register array with precision {@code p}, once that set outgrows the registers.
 */
@Private
public final class HyperLogLogPlus implements Serializable {

  private static final int[] EMPTY_SPARSE = new int[0];

  private static final int INITIAL_TEMP_SET_CAPACITY = 4;

  /** Ratio of the sparse set size to the temp set size. */
  private static final int SPARSE_SET_TEMP_SET_RATIO = 4;

  /** Version of the serialized form, written negated. */
  private static final int VERSION = 2;

  private enum Format {
    SPARSE, NORMAL
  }

  private Format format;
  private RegisterSet registerSet;
  private final int m;
  private final int p;

  // Sparse versions of m and p.
  private int sm;
  private int sp;

  private final double alphaMM;

  // How big the sparse set is allowed to get before converting to the normal mode.
  private int sparseSetThreshold;

  private int[] tmpSet;
  private int tmpIndex = 0;
  private int[] sparseSet;

  /**
   * @param p the precision of the normal mode, at least 4
   * @param sp the precision of the sparse mode, at least {@code p} and at most 32, or 0 to start
   *           in the normal mode
   */
  public HyperLogLogPlus(int p, int sp) {
    this(p, sp, null, null);
  }

  private HyperLogLogPlus(int p, int sp, int[] sparseSet, RegisterSet registerSet) {
    if ((p < 4) || ((p > sp) && (sp != 0))) {
      throw new IllegalArgumentException("p must be between 4 and sp (inclusive)");
    }
    if (sp > 32) {
      throw new IllegalArgumentException("sp values greater than 32 not supported");
    }

    this.p = p;
    m = p > 30 ? Integer.MAX_VALUE : 1 << p;
    format = Format.NORMAL;
    this.registerSet = registerSet;
    if (registerSet == null) {
      if (sp > 0) {
        format = Format.SPARSE;
        this.sp = sp;
        sm = sp > 30 ? Integer.MAX_VALUE : 1 << sp;
        this.sparseSet = sparseSet == null ? EMPTY_SPARSE : sparseSet;
        sparseSetThreshold = (int) (m * 0.75);
      } else {
        this.registerSet = new RegisterSet(m);
      }
    }

    this.alphaMM = getAlphaMM(p, m);
  }

  public void offer(Object o) {
    offerHashed(hash64(o));
  }

  @VisibleForTesting
  void offerHashed(long hashedLong) {
    if (format == Format.NORMAL) {
      // The first p bits are the register index. The run length counts the leading zeros of
      // the remaining bits plus one; the bit set at position p - 1 bounds it.
      final long idx = hashedLong >>> (64 - p);
      final int runLength =
        Long.numberOfLeadingZeros((hashedLong << this.p) | (long) (1 << (this.p - 1))) + 1;
      registerSet.updateIfGreater((int) idx, runLength);
    } else {
      int k = encodeHash(hashedLong, p, sp);
      if (tmpSet == null) {
        tmpSet = new int[INITIAL_TEMP_SET_CAPACITY];
      }
      tmpSet[tmpIndex++] = k;
      if (tmpIndex >= tmpSet.length) {
        mergeTempList();
      }
    }
  }

  /**
   * Converts from the sparse mode to the normal mode. Each sparse index is truncated to p bits
   * and its run length goes into that register; collisions keep the maximum.
   */
  private void convertToNormal() {
    this.registerSet = new RegisterSet(1 << p);
    for (int k : sparseSet) {
      int idx = getIndex(k, p);
      int r = decodeRunLength(k);
      registerSet.updateIfGreater(idx, r);
    }
    format = Format.NORMAL;
    tmpSet = null;
    sparseSet = null;
  }

  /**
   * Encodes the first sp bits of the hash, idx', for the sparse mode. If the sp - p bits of idx'
   * after the first p bits are all zero, they do not determine the run length, so the inverted
   * run length is appended and the flag bit is 1:
   * <pre>
   *   | idx' (sp bits) | run length ^ 63 (6 bits) | 1 |
   * </pre>
   * Otherwise the run length can be recovered from idx' and the flag bit is 0:
   * <pre>
   *   | idx' (sp bits) | 0 |
   * </pre>
   */
  private static int encodeHash(long x, int p, int sp) {
    int idx = (int) (x >>> (64 - sp));
    int zeroTest = 0;
    if (p < sp) {
      zeroTest = idx << ((32 - sp) + p);
    }
    if (zeroTest == 0) {
      final int runLength = Long.numberOfLeadingZeros((x << p) | (long) (1 << (p - 1))) + 1;
      int invrl = runLength ^ 63;
      return (((idx << 6) | invrl) << 1) | 1;
    } else {
      return idx << 1;
    }
  }

  private int decodeRunLength(int k) {
    if ((k & 1) == 1) {
      return ((k >>> 1) & 63) ^ 63;
    } else {
      // Skip the 31 - sp unused bits and the p index bits, then count up to the first 1.
      return Integer.numberOfLeadingZeros(k << (p + (31 - sp))) + 1;
    }
  }

  /** Returns idx' of an encoded hash. */
  private static int getSparseIndex(int k) {
    if ((k & 1) == 1) {
      return k >>> 7;
    } else {
      return k >>> 1;
    }
  }

  /** Returns the p-bit register index of an encoded hash. */
  private int getIndex(int k, int p) {
    int sparseIndex = getSparseIndex(k);
    return sparseIndex >>> (sp - p);
  }

  /**
   * Returns the cardinality estimate: linear counting in the sparse mode, and the bias-corrected
   * HyperLogLog estimate in the normal mode.
   */
  public long cardinality() {
    if (format == Format.SPARSE) {
      mergeTempList();
    }
    if (format == Format.SPARSE) {
      return Math.round(linearCounting(sm, sm - sparseSet.length));
    }

    double registerSum = 0;
    int count = registerSet.count;
    double zeros = 0;
    for (int j = 0; j < registerSet.count; j++) {
      int val = registerSet.get(j);
      registerSum += Math.scalb(1d, -val);
      if (val == 0) {
        zeros++;
      }
    }

    double estimate = alphaMM * (1 / registerSum);
    double estimatePrime = estimate;
    if (estimate <= (5 * m)) {
      estimatePrime = estimate - getEstimateBias(estimate, p);
    }
    double h;
    if (zeros > 0) {
      h = linearCounting(count, zeros);
    } else {
      h = estimatePrime;
    }
    // When p is large the threshold is just 5 * m.
    if (((p <= 18) && (h < HyperLogLogPlusBiasData.THRESHOLD[p - 4])) ||
        ((p > 18) && (estimate <= (5 * m)))) {
      return Math.round(h);
    } else {
      return Math.round(estimatePrime);
    }
  }

  private static double getAlphaMM(final int p, final int m) {
    switch (p) {
      case 4:
        return 0.673 * m * m;
      case 5:
        return 0.697 * m * m;
      case 6:
        return 0.709 * m * m;
      default:
        return (0.7213 / (1 + 1.079 / m)) * m * m;
    }
  }

  private static double linearCounting(int m, double v) {
    return m * Math.log(m / v);
  }

  private static double getEstimateBias(double estimate, int p) {
    // There is no bias correction above p = 18.
    if (p > 18) {
      return 0;
    }
    double[] estimateVector = HyperLogLogPlusBiasData.RAW_ESTIMATE[p - 4];
    SortedMap<Double, Integer> estimateDistances = calcDistances(estimate, estimateVector);
    int[] nearestNeighbors = getNearestNeighbors(estimateDistances);
    return getBias(nearestNeighbors, p);
  }

  private static double getBias(int[] nearestNeighbors, int p) {
    double[] biasVector = HyperLogLogPlusBiasData.BIAS[p - 4];
    double biasTotal = 0.0d;
    for (int nearestNeighbor : nearestNeighbors) {
      biasTotal += biasVector[nearestNeighbor];
    }
    return biasTotal / nearestNeighbors.length;
  }

  private static int[] getNearestNeighbors(SortedMap<Double, Integer> distanceMap) {
    int[] nearest = new int[6];
    int i = 0;
    for (Integer index : distanceMap.values()) {
      nearest[i++] = index;
      if (i >= 6) {
        break;
      }
    }
    return nearest;
  }

  // Equal distances share a key, so the later index replaces the earlier one.
  private static SortedMap<Double, Integer> calcDistances(
      double estimate, double[] estimateVector) {
    SortedMap<Double, Integer> distances = new TreeMap<>();
    int index = 0;
    for (double anEstimateVector : estimateVector) {
      distances.put(Math.pow(estimate - anEstimateVector, 2), index++);
    }
    return distances;
  }

  /**
   * Merges the sorted temp list into the sparse set, keeping one entry per idx'. Among entries
   * with the same idx', the smallest encoding has the largest run length, because the run length
   * is stored inverted.
   */
  private static int[] merge(int[] set, int[] tmp) {
    int setLength = set == null ? 0 : set.length;
    int[] newSet = new int[setLength + tmp.length];
    int newSetCounter = 0;
    int seti = 0;
    int tmpi = 0;
    while ((seti < setLength) || (tmpi < tmp.length)) {
      if (seti >= setLength) {
        int tmpVal = tmp[tmpi];
        newSet[newSetCounter++] = tmpVal;
        tmpi++;
        tmpi = consumeDuplicates(tmp, getSparseIndex(tmpVal), tmpi);
      } else if (tmpi >= tmp.length) {
        newSet[newSetCounter++] = set[seti++];
      } else {
        int setVal = set[seti];
        int tmpVal = tmp[tmpi];

        if (getSparseIndex(setVal) == getSparseIndex(tmpVal)) {
          newSet[newSetCounter++] = Math.min(setVal, tmpVal);
          tmpi++;
          tmpi = consumeDuplicates(tmp, getSparseIndex(tmpVal), tmpi);
          seti++;
        } else if (getSparseIndex(setVal) < getSparseIndex(tmpVal)) {
          newSet[newSetCounter++] = setVal;
          seti++;
        } else {
          newSet[newSetCounter++] = tmpVal;
          tmpi++;
          tmpi = consumeDuplicates(tmp, getSparseIndex(tmpVal), tmpi);
        }
      }
    }
    return (newSetCounter < newSet.length) ? Arrays.copyOf(newSet, newSetCounter) : newSet;
  }

  /** Skips the entries of the temp list that have the given idx'. */
  private static int consumeDuplicates(int[] tmp, int tmpIdx, int tmpi) {
    while (tmpi < tmp.length) {
      int nextTmp = tmp[tmpi];
      int nextTmpIdx = getSparseIndex(nextTmp);
      if (tmpIdx != nextTmpIdx) {
        return tmpi;
      }
      tmpi++;
    }
    return tmpi;
  }

  /** Merges the sparse set of another estimator into this one's. Neither has duplicates. */
  private int[] mergeEstimators(HyperLogLogPlus other) {
    int[] tmp = other.sparseSet;
    int[] set = sparseSet;

    int[] newSet = new int[set.length + tmp.length];
    int newSetCounter = 0;
    int seti = 0;
    int tmpi = 0;
    while ((seti < set.length) || (tmpi < tmp.length)) {
      if (seti >= set.length) {
        newSet[newSetCounter++] = tmp[tmpi++];
      } else if (tmpi >= tmp.length) {
        newSet[newSetCounter++] = set[seti++];
      } else {
        int setVal = set[seti];
        int tmpVal = tmp[tmpi];

        if (getSparseIndex(setVal) == getSparseIndex(tmpVal)) {
          newSet[newSetCounter++] = Math.min(setVal, tmpVal);
          tmpi++;
          seti++;
        } else if (getSparseIndex(setVal) < getSparseIndex(tmpVal)) {
          newSet[newSetCounter++] = setVal;
          seti++;
        } else {
          newSet[newSetCounter++] = tmpVal;
          tmpi++;
        }
      }
    }
    return (newSetCounter < newSet.length) ? Arrays.copyOf(newSet, newSetCounter) : newSet;
  }

  /**
   * Merges the temp list into the sparse set, converting to the normal mode if the sparse set
   * passes the threshold. The temp list is resized to a quarter of the sparse set once it is
   * less than half that size.
   */
  private void mergeTempList() {
    if (tmpIndex > 0) {
      int[] sortedSet = sortEncodedSet(tmpSet, tmpIndex);
      sparseSet = merge(sparseSet, sortedSet);
      tmpIndex = 0;
      if (sparseSet.length > sparseSetThreshold) {
        convertToNormal();
      } else if ((tmpSet.length * 2) < (sparseSet.length / SPARSE_SET_TEMP_SET_RATIO)) {
        tmpSet = new int[sparseSet.length / SPARSE_SET_TEMP_SET_RATIO];
      }
    }
  }

  private static int transformToSortRepresentation(int x) {
    if ((x & 1) == 0) {
      return (x << 6) ^ 0x8000007F;
    } else {
      return x ^ 0x80000001;
    }
  }

  private static int transformFromSortRepresentation(int x) {
    if ((x & 1) == 1) {
      return (x ^ 0x80000040) >>> 6;
    } else {
      return x ^ 0x80000001;
    }
  }

  @VisibleForTesting
  static int[] sortEncodedSet(int[] encodedSet, int validIndex) {
    int[] result = new int[validIndex];
    for (int i = 0; i < validIndex; ++i) {
      result[i] = transformToSortRepresentation(encodedSet[i]);
    }

    Arrays.sort(result);

    for (int i = 0; i < validIndex; ++i) {
      result[i] = transformFromSortRepresentation(result[i]);
    }
    return result;
  }

  /**
   * Adds all the elements of another estimator with the same p to this one. A sparse estimator
   * stays sparse unless the merged set passes the threshold.
   */
  public void addAll(HyperLogLogPlus other) {
    if (other.p != p) {
      throw new IllegalArgumentException("Cannot merge estimators of different precisions");
    }
    if (format == Format.SPARSE) {
      mergeTempList();
    }
    if (other.format == Format.SPARSE) {
      other.mergeTempList();
    }

    if ((format == Format.NORMAL) && (other.format == Format.NORMAL)) {
      registerSet.merge(other.registerSet);
      return;
    }

    if ((format == Format.SPARSE) && (other.format == Format.SPARSE)) {
      sparseSet = mergeEstimators(other);
      if (sparseSet.length > sparseSetThreshold) {
        convertToNormal();
      }
      return;
    }

    if ((format == Format.SPARSE) && (other.format == Format.NORMAL)) {
      convertToNormal();
      registerSet.merge(other.registerSet);
      return;
    }

    // This estimator is normal and the other is sparse: update only the registers it touches.
    for (int k : other.sparseSet) {
      int idx = other.getIndex(k, p);
      int r = other.decodeRunLength(k);
      registerSet.updateIfGreater(idx, r);
    }
  }

  /** Writes this estimator in the version 2 format of stream-lib's {@code getBytes}. */
  public void writeTo(DataOutput out) throws IOException {
    out.writeInt(-VERSION);
    writeUnsignedVarInt(p, out);
    writeUnsignedVarInt(sp, out);
    if (format == Format.SPARSE) {
      mergeTempList();
    }
    if (format == Format.NORMAL) {
      writeUnsignedVarInt(0, out);
      writeUnsignedVarInt(registerSet.bits.length * 4, out);
      for (int x : registerSet.bits) {
        out.writeInt(x);
      }
    } else {
      writeUnsignedVarInt(1, out);
      writeUnsignedVarInt(sparseSet.length, out);
      int prevMergedDelta = 0;
      for (int k : sparseSet) {
        writeUnsignedVarInt(k - prevMergedDelta, out);
        prevMergedDelta = k;
      }
    }
  }

  /** Reads an estimator written by {@link #writeTo}. */
  public static HyperLogLogPlus readFrom(DataInput in) throws IOException {
    int version = in.readInt();
    if (version != -VERSION) {
      throw new IOException("Unsupported HyperLogLogPlus serialization version: " + -version);
    }
    int p = readUnsignedVarInt(in);
    int sp = readUnsignedVarInt(in);
    int formatType = readUnsignedVarInt(in);
    if (formatType == 0) {
      int[] bits = new int[readUnsignedVarInt(in) / 4];
      for (int i = 0; i < bits.length; i++) {
        bits[i] = in.readInt();
      }
      return new HyperLogLogPlus(p, sp, null, new RegisterSet(1 << p, bits));
    } else {
      int[] sparseSet = new int[readUnsignedVarInt(in)];
      int prevDeltaRead = 0;
      for (int i = 0; i < sparseSet.length; i++) {
        int nextVal = readUnsignedVarInt(in) + prevDeltaRead;
        sparseSet[i] = nextVal;
        prevDeltaRead = nextVal;
      }
      return new HyperLogLogPlus(p, sp, sparseSet, null);
    }
  }

  private static void writeUnsignedVarInt(int value, DataOutput out) throws IOException {
    while ((value & 0xFFFFFF80) != 0L) {
      out.writeByte((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    out.writeByte(value & 0x7F);
  }

  private static int readUnsignedVarInt(DataInput in) throws IOException {
    int value = 0;
    int i = 0;
    int b;
    while (((b = in.readByte()) & 0x80) != 0) {
      value |= (b & 0x7F) << i;
      i += 7;
      if (i > 35) {
        throw new IOException("Variable length quantity is too long");
      }
    }
    return value | (b << i);
  }

  /** MurmurHash2 64-bit of the UTF-8 bytes of a string, of a byte array, or of toString(). */
  private static long hash64(Object o) {
    if (o == null) {
      return 0L;
    } else if (o instanceof String s) {
      final byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
      return hash64(bytes, bytes.length, 0xe17a1465);
    } else if (o instanceof byte[] bytes) {
      return hash64(bytes, bytes.length, 0xe17a1465);
    }
    return hash64(o.toString());
  }

  private static long hash64(final byte[] data, int length, int seed) {
    final long m = 0xc6a4a7935bd1e995L;
    final int r = 47;

    long h = (seed & 0xffffffffL) ^ (length * m);

    int length8 = length / 8;
    for (int i = 0; i < length8; i++) {
      final int i8 = i * 8;
      long k = ((long) data[i8 + 0] & 0xff) + (((long) data[i8 + 1] & 0xff) << 8)
        + (((long) data[i8 + 2] & 0xff) << 16) + (((long) data[i8 + 3] & 0xff) << 24)
        + (((long) data[i8 + 4] & 0xff) << 32) + (((long) data[i8 + 5] & 0xff) << 40)
        + (((long) data[i8 + 6] & 0xff) << 48) + (((long) data[i8 + 7] & 0xff) << 56);

      k *= m;
      k ^= k >>> r;
      k *= m;

      h ^= k;
      h *= m;
    }

    int remaining = length % 8;
    if (remaining > 0) {
      int tail = length & ~7;
      for (int i = remaining - 1; i >= 0; i--) {
        h ^= (long) (data[tail + i] & 0xff) << (8 * i);
      }
      h *= m;
    }

    h ^= h >>> r;
    h *= m;
    h ^= h >>> r;

    return h;
  }

  private Object writeReplace() {
    return new SerializationHolder(this);
  }

  /** Java-serializes an estimator in the compact form of {@link #writeTo}. */
  private static final class SerializationHolder implements Serializable {

    private static final long serialVersionUID = 1L;

    private transient HyperLogLogPlus hll;

    SerializationHolder(HyperLogLogPlus hll) {
      this.hll = hll;
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
      hll.writeTo(out);
    }

    private void readObject(ObjectInputStream in) throws IOException {
      hll = readFrom(in);
    }

    private Object readResolve() {
      return hll;
    }
  }

  /** HyperLogLog registers of 5 bits each, packed six to an int. */
  private static final class RegisterSet {

    private static final int LOG2_BITS_PER_WORD = 6;
    private static final int REGISTER_SIZE = 5;

    final int count;
    final int[] bits;

    RegisterSet(int count) {
      this(count, new int[getSizeForCount(count)]);
    }

    RegisterSet(int count, int[] bits) {
      this.count = count;
      this.bits = bits;
    }

    private static int getSizeForCount(int count) {
      int bits = count / LOG2_BITS_PER_WORD;
      if (bits == 0) {
        return 1;
      } else if (bits % Integer.SIZE == 0) {
        return bits;
      } else {
        return bits + 1;
      }
    }

    int get(int position) {
      int bucketPos = position / LOG2_BITS_PER_WORD;
      int shift = REGISTER_SIZE * (position - (bucketPos * LOG2_BITS_PER_WORD));
      return (bits[bucketPos] & (0x1f << shift)) >>> shift;
    }

    void updateIfGreater(int position, int value) {
      int bucket = position / LOG2_BITS_PER_WORD;
      int shift = REGISTER_SIZE * (position - (bucket * LOG2_BITS_PER_WORD));
      int mask = 0x1f << shift;

      // Use long to avoid sign issues with the left-most shift.
      long curVal = bits[bucket] & mask;
      long newVal = value << shift;
      if (curVal < newVal) {
        bits[bucket] = (int) ((bits[bucket] & ~mask) | newVal);
      }
    }

    void merge(RegisterSet that) {
      for (int bucket = 0; bucket < bits.length; bucket++) {
        int word = 0;
        for (int j = 0; j < LOG2_BITS_PER_WORD; j++) {
          int mask = 0x1f << (REGISTER_SIZE * j);

          int thisVal = bits[bucket] & mask;
          int thatVal = that.bits[bucket] & mask;
          word |= (thisVal < thatVal) ? thatVal : thisVal;
        }
        bits[bucket] = word;
      }
    }
  }
}
