/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.util.collection

import java.io.{ByteArrayInputStream, DataInputStream, IOException}
import java.nio.charset.StandardCharsets

import org.apache.spark.SparkFunSuite
import org.apache.spark.util.Utils

class HyperLogLogPlusSuite extends SparkFunSuite {

  // Estimates that HyperLogLogPlus of stream-lib 2.9.8 returns for the n values 0 until n:
  // offered as Ints; offered as the Strings nonAscii(i); offered as Ints round-robin to three
  // estimators that are then merged; and offered as the Strings nonAscii(i), the first 90% to
  // one estimator and the rest to another, with the latter merging the former.
  private val streamLibEstimates = Seq(
    // (p, sp, n, ints, strings, merged ints, merged strings)
    (4, 0, 1, 1, 1, 1, 1),
    (4, 0, 100, 73, 97, 73, 97),
    (4, 0, 5000, 4383, 4666, 4383, 4666),
    (4, 0, 100000, 100254, 105033, 100254, 105033),
    (10, 0, 1, 1, 1, 1, 1),
    (10, 0, 100, 97, 102, 97, 102),
    (10, 0, 5000, 4941, 4872, 4941, 4872),
    (10, 0, 100000, 101328, 100106, 101328, 100106),
    (14, 0, 1, 1, 1, 1, 1),
    (14, 0, 100, 100, 100, 100, 100),
    (14, 0, 5000, 4974, 5086, 4974, 5086),
    (14, 0, 100000, 99571, 100749, 99571, 100749),
    (18, 0, 1, 1, 1, 1, 1),
    (18, 0, 100, 100, 100, 100, 100),
    (18, 0, 5000, 4994, 5026, 4994, 5026),
    (18, 0, 100000, 99905, 100142, 99905, 100142),
    (20, 0, 1, 1, 1, 1, 1),
    (20, 0, 100, 100, 100, 100, 100),
    (20, 0, 5000, 5001, 5006, 5001, 5006),
    (20, 0, 100000, 99899, 100059, 99899, 100059),
    (10, 10, 1, 1, 1, 1, 1),
    (10, 10, 100, 97, 102, 97, 102),
    (10, 10, 5000, 4941, 4872, 4941, 4872),
    (10, 10, 100000, 101328, 100106, 101328, 100106),
    (12, 20, 1, 1, 1, 1, 1),
    (12, 20, 100, 100, 100, 100, 100),
    (12, 20, 5000, 4950, 5092, 4950, 5092),
    (12, 20, 100000, 98247, 99094, 98247, 99094),
    (14, 25, 1, 1, 1, 1, 1),
    (14, 25, 100, 100, 100, 100, 100),
    (14, 25, 5000, 5000, 5000, 5000, 5000),
    (14, 25, 100000, 99571, 100749, 99571, 100749),
    (20, 25, 1, 1, 1, 1, 1),
    (20, 25, 100, 100, 100, 100, 100),
    (20, 25, 5000, 5000, 5000, 5000, 5000),
    (20, 25, 100000, 100027, 100000, 100027, 100000)
  )

  // A non-ASCII prefix, so that the UTF-8 encoding of strings is part of what the estimates pin.
  private def nonAscii(i: Int): String = s"${0x503c.toChar}$i"

  private def estimator(p: Int, sp: Int, values: Iterable[Any]): HyperLogLogPlus = {
    val hll = new HyperLogLogPlus(p, sp)
    values.foreach(hll.offer)
    hll
  }

  test("estimates match stream-lib 2.9.8") {
    streamLibEstimates.foreach { case (p, sp, n, ints, strings, mergedInts, mergedStrings) =>
      val clue = s"p = $p, sp = $sp, n = $n"
      val stringValues = (0 until n).map(nonAscii)
      assert(estimator(p, sp, 0 until n).cardinality() === ints, clue)
      assert(estimator(p, sp, stringValues).cardinality() === strings, clue)

      val parts = (0 until 3).map(r => estimator(p, sp, r until n by 3))
      parts(0).addAll(parts(1))
      parts(0).addAll(parts(2))
      assert(parts(0).cardinality() === mergedInts, clue)

      val (first, rest) = stringValues.splitAt(n * 9 / 10)
      val small = estimator(p, sp, rest)
      small.addAll(estimator(p, sp, first))
      assert(small.cardinality() === mergedStrings, clue)
    }
  }

  test("byte arrays are hashed like the strings they encode") {
    val strings = (0 until 1000).map(nonAscii)
    val bytes = strings.map(_.getBytes(StandardCharsets.UTF_8))
    assert(estimator(14, 25, bytes).cardinality() === estimator(14, 25, strings).cardinality())
    assert(estimator(10, 0, bytes).cardinality() === estimator(10, 0, strings).cardinality())
  }

  test("Java serialization keeps the estimate and the estimator stays usable") {
    // 100 values keep (14, 25) sparse; 100000 values switch it to the normal mode.
    Seq((14, 25, 100), (14, 25, 100000), (14, 0, 1000)).foreach { case (p, sp, n) =>
      val clue = s"p = $p, sp = $sp, n = $n"
      val original = estimator(p, sp, 0 until n)
      val copy = Utils.deserialize[HyperLogLogPlus](Utils.serialize(original))
      assert(copy.cardinality() === original.cardinality(), clue)

      (n until 2 * n).foreach { i =>
        original.offer(i)
        copy.offer(i)
      }
      assert(copy.cardinality() === original.cardinality(), clue)
      copy.addAll(estimator(p, sp, 0 until 3 * n))
      assert(copy.cardinality() === estimator(p, sp, 0 until 3 * n).cardinality(), clue)
    }
  }

  test("addAll rejects an estimator of a different precision") {
    val e = intercept[IllegalArgumentException] {
      new HyperLogLogPlus(10, 0).addAll(new HyperLogLogPlus(11, 0))
    }
    assert(e.getMessage === "Cannot merge estimators of different precisions")
  }

  test("readFrom rejects an unknown version") {
    // The version is written negated, so -3 is version 3.
    val bytes = Array[Byte](-1, -1, -1, -3)
    val e = intercept[IOException] {
      HyperLogLogPlus.readFrom(new DataInputStream(new ByteArrayInputStream(bytes)))
    }
    assert(e.getMessage === "Unsupported HyperLogLogPlus serialization version: 3")
  }
}
