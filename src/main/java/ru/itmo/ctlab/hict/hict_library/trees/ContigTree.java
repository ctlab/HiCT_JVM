/*
 * MIT License
 *
 * Copyright (c) 2021-2026. Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis and Computer Technologies Laboratory ITMO University team.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package ru.itmo.ctlab.hict.hict_library.trees;

import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.resolution.ResolutionDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ContigHideType;
import ru.itmo.ctlab.hict.hict_library.domain.QueryLengthUnit;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

public class ContigTree implements Iterable<ContigTree.Node> {
  private static final Random rnd = new Random();
  @Getter
  private final ReadWriteLock rootLock = new ReentrantReadWriteLock();
  @Getter
  private @Nullable Node root;
  @Getter
  private final @NotNull ru.itmo.ctlab.hict.hict_library.history.VersionedMap<Integer, ContigDescriptor> contigDescriptors = new ru.itmo.ctlab.hict.hict_library.history.VersionedMap<>();

  @Override
  public Iterator<Node> iterator() {
    final Node rootSnapshot;
    try {
      this.rootLock.readLock().lock();
      rootSnapshot = this.root;
    } finally {
      this.rootLock.readLock().unlock();
    }
    if (rootSnapshot != null) {
      return rootSnapshot.iterator();
    } else {
      return new Iterator<Node>() {
        @Override
        public boolean hasNext() {
          return false;
        }

        @Override
        public Node next() {
          throw new NoSuchElementException();
        }
      };
    }
  }

  public void traverse(final @NotNull Consumer<@NotNull Node> traverseFn) {
    try {
      this.rootLock.readLock().lock();
      Node.traverseNode(
        this.root,
        traverseFn
      );
    } finally {
      this.rootLock.readLock().unlock();
    }
  }

  public void commitExposedSegment(final @NotNull @NonNull Node.ExposedSegment exposedSegment) {
    final var le = Node.mergeNodes(new Node.SplitResult(exposedSegment.less(), exposedSegment.segment()));
    final var sg = Node.mergeNodes(new Node.SplitResult(le, exposedSegment.greater()));
    try {
      this.rootLock.writeLock().lock();
      this.root = sg;
    } finally {
      this.rootLock.writeLock().unlock();
    }
  }

  public void commitRoot(final @Nullable Node newRoot) {
    try {
      this.rootLock.writeLock().lock();
      this.root = newRoot;
    } finally {
      this.rootLock.writeLock().unlock();
    }
  }

  /** Copy descriptors instead of mutating visibility shared with older roots. */
  public void mapDescriptors(java.util.function.UnaryOperator<ContigDescriptor> transform) {
    rootLock.writeLock().lock();
    try { root = mapDescriptors(root, transform); }
    finally { rootLock.writeLock().unlock(); }
  }
  private Node mapDescriptors(Node node, java.util.function.UnaryOperator<ContigDescriptor> transform) {
    if (node == null) return null;
    var left = mapDescriptors(node.left, transform);
    var right = mapDescriptors(node.right, transform);
    var descriptor = transform.apply(node.contigDescriptor);
    if (left == node.left && right == node.right && descriptor == node.contigDescriptor) return node;
    contigDescriptors.put(descriptor.getContigId(), descriptor);
    return node.cloneBuilder().left(left).right(right).contigDescriptor(descriptor).build().updateSizes();
  }

  public List<ContigTuple> getOrderedContigList() {
    rootLock.readLock().lock();
    try { return orderedContigs(root); }
    finally { rootLock.readLock().unlock(); }
  }

  public static List<ContigTuple> orderedContigs(Node root) {
    final List<ContigTuple> descriptors = new ArrayList<>();
    Node.traverseNode(root, node -> descriptors.add(new ContigTuple(node.contigDescriptor, node.getTrueDirection())));
    return descriptors;
  }

  public long getLengthInUnits(final @NotNull QueryLengthUnit units, final @NotNull ResolutionDescriptor resolution) {
    try {
      this.rootLock.readLock().lock();
      return this.root == null ? 0L : this.root.getSubtreeLengthInUnits(units, resolution);
    } finally {
      this.rootLock.readLock().unlock();
    }
  }

  public void appendContig(final ContigDescriptor contigDescriptor, final ContigDirection contigDirection) {
    final Node newNode = Node.createNodeFromDescriptor(contigDescriptor, contigDirection);
    try {
      this.rootLock.writeLock().lock();
      this.root = Node.mergeNodes(new Node.SplitResult(this.root, newNode));
      this.contigDescriptors.put(contigDescriptor.getContigId(), contigDescriptor);
    } finally {
      this.rootLock.writeLock().unlock();
    }
  }

  public Node.ExposedSegment expose(final @NotNull ResolutionDescriptor resolution, final long startIncl, final long endExcl, final QueryLengthUnit units) {
    final Node rootSnapshot;
    try {
      this.rootLock.readLock().lock();
      rootSnapshot = this.root;
    } finally {
      this.rootLock.readLock().unlock();
    }
    return Node.exposeNodeByLength(rootSnapshot, resolution, startIncl, endExcl, units);
  }

  @Builder
  @Getter
  public static class Node implements Iterable<Node> {
    final ContigDescriptor contigDescriptor;
    final long yPriority;
    final Node left;
    final Node right;
    final long subtreeCount;
    final long[] subtreeLengthBins;
    final long[] subtreeLengthPixels;
    final boolean needsChangingDirection;
    final ContigDirection contigDirection;


    public static @Nullable Node leftmost(final @Nullable Node t) {
      return extremeNode(t, false);
    }

    public static @Nullable Node rightmost(final @Nullable Node t) {
      return extremeNode(t, true);
    }

    private static @Nullable Node extremeNode(final @Nullable Node t, final boolean rightmost) {
      var node = t;
      while (node != null) {
        // Propagate ancestor reversals before choosing a child or reading its direction.
        node = node.push();
        final var candidate = rightmost ? node.right : node.left;
        if (candidate == null) {
          return node;
        }
        node = candidate;
      }
      return null;
    }

    public static Node createNodeFromDescriptor(final ContigDescriptor contigDescriptor, final ContigDirection contigDirection) {
      final var resolutionCount = contigDescriptor.getLengthBinsAtResolution().length;
      final long[] subtreeLengthPixels = new long[resolutionCount];
      final long[] lengthBins = contigDescriptor.getLengthBinsAtResolution();
      for (int resolutionIdx = 0; resolutionIdx < resolutionCount; resolutionIdx++) {
        subtreeLengthPixels[resolutionIdx] = (contigDescriptor.getPresenceAtResolution().get(resolutionIdx) == ContigHideType.SHOWN) ? lengthBins[resolutionIdx] : 0L;
      }
      return Node.builder()
        .contigDescriptor(contigDescriptor)
        .subtreeCount(1L)
        .needsChangingDirection(false)
        .subtreeLengthBins(lengthBins)
        .subtreeLengthPixels(subtreeLengthPixels)
        .yPriority(rnd.nextLong(-(Long.MAX_VALUE / 4), Long.MAX_VALUE / 4))
        .contigDirection(contigDirection)
        .left(null)
        .right(null)
        .build();
    }

    public static SplitResult splitNodeByLength(final ResolutionDescriptor resolutionDescriptor, final Node t, final long k, final boolean includeEqualToTheLeft, final boolean excludeHiddenContigs) {
      if (t == null) {
        return new SplitResult(null, null);
      }
      if (k <= 0) {
        return new SplitResult(null, t);
      }
      final var newTree = t.push().updateSizes();
      final int resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
      final long leftLength;
      if (newTree.left != null) {
        if (excludeHiddenContigs) {
          leftLength = newTree.left.subtreeLengthPixels[resolutionOrder];
        } else {
          leftLength = newTree.left.subtreeLengthBins[resolutionOrder];
        }
      } else {
        leftLength = 0L;
      }

      if (k <= leftLength) {
        final var sp = splitNodeByLength(resolutionDescriptor, newTree.left, k, includeEqualToTheLeft, excludeHiddenContigs);

        final var newRightSplit = newTree.cloneBuilder().left(sp.right).build().updateSizes();

        return new SplitResult(sp.left, newRightSplit);
      } else {
        final var nodeLength = newTree.contigDescriptor.getLengthInUnits(excludeHiddenContigs ? QueryLengthUnit.PIXELS : QueryLengthUnit.BINS, resolutionDescriptor);
        if (k < leftLength + nodeLength) {
          if (includeEqualToTheLeft) {
            final var new_t = newTree.cloneBuilder().right(null).build().updateSizes();
            return new SplitResult(new_t, newTree.right);
          } else {
            final var new_t = newTree.cloneBuilder().left(null).build().updateSizes();
            return new SplitResult(newTree.left, new_t);
          }
        } else {
          final var sp = splitNodeByLength(resolutionDescriptor, newTree.right, k - (leftLength + nodeLength), includeEqualToTheLeft, excludeHiddenContigs);
          final var new_t = newTree.cloneBuilder().right(sp.left).build().updateSizes();
          return new SplitResult(new_t, sp.right);
        }
      }
    }

    public static Node mergeNodes(final SplitResult sp) {
      if (sp.left == null) {
        return sp.right;
      }
      if (sp.right == null) {
        return sp.left;
      }

      final var t1 = sp.left.push();
      final var t2 = sp.right.push();

      if (t1.yPriority > t2.yPriority) {
        return t1.cloneBuilder().right(mergeNodes(new SplitResult(t1.right, t2))).build().updateSizes();
      } else {
        return t2.cloneBuilder().left(mergeNodes(new SplitResult(t1, t2.left))).build().updateSizes();
      }
    }

    public static SplitResult splitNodeByCount(final Node t, final long k) {
      if (t == null) {
        return new SplitResult(null, null);
      }
      final var newTree = t.push();
      final var leftCount = (newTree.left != null) ? newTree.left.subtreeCount : 0L;

      if (leftCount >= k) {
        final var sp = splitNodeByCount(newTree.left, k);
        return new SplitResult(sp.left, newTree.cloneBuilder().left(sp.right).build().updateSizes());
      } else {
        final var sp = splitNodeByCount(newTree.right, k - leftCount - 1);
        return new SplitResult(newTree.cloneBuilder().right(sp.left).build().updateSizes(), sp.right);
      }
    }

    public static SplitResult splitNodeByLength(final @NotNull ResolutionDescriptor resolutionDescriptor, final Node t, final long k, final boolean includeEqualToTheLeft, final QueryLengthUnit units) {
      return switch (units) {
        case BASE_PAIRS, BINS -> splitNodeByLength(resolutionDescriptor, t, k, includeEqualToTheLeft, false);
        case PIXELS -> splitNodeByLength(resolutionDescriptor, t, k, includeEqualToTheLeft, true);
      };
    }

    public static ExposedSegment exposeNodeByLength(final Node node, final @NotNull ResolutionDescriptor resolutionDescriptor, final long startIncl, final long endExcl, final QueryLengthUnit units) {
      if (node != null) {
        final var sp1 = splitNodeByLength(resolutionDescriptor, node, endExcl, true, units);
        final var sp2 = splitNodeByLength(resolutionDescriptor, sp1.left, startIncl, false, units);
        return new ExposedSegment(sp2.left, sp2.right, sp1.right);
      } else {
        return new ExposedSegment(null, null, null);
      }
    }

    public @NotNull Node leftmost() {
      return leftmost(this);
    }

    public @NotNull Node rightmost() {
      return rightmost(this);
    }

    public static void traverseNode(final Node node, final Consumer<Node> f) {
      if (node != null) {
        final var newNode = node.push();
        traverseNode(newNode.left, f);
        f.accept(newNode);
        traverseNode(newNode.right, f);
      }
    }

    public static void traverseNodeAtResolution(final Node node, final ResolutionDescriptor resolutionDescriptor, final Consumer<Node> f) {
      if (node != null) {
        final var resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
        final var newNode = node.push();
        traverseNodeAtResolution(newNode.left, resolutionDescriptor, f);
        if (ContigHideType.SHOWN.equals(newNode.getContigDescriptor().getPresenceAtResolution().get(resolutionOrder))) {
          f.accept(newNode);
        }
        traverseNodeAtResolution(newNode.right, resolutionDescriptor, f);
      }
    }

    public static @Nullable Node leftmostVisibleNode(final Node node, final ResolutionDescriptor resolutionDescriptor) {
      return extremeVisibleNode(node, resolutionDescriptor, false);
    }

    public static @Nullable Node rightmostVisibleNode(final Node node, final ResolutionDescriptor resolutionDescriptor) {
      return extremeVisibleNode(node, resolutionDescriptor, true);
    }

    private static @Nullable Node extremeVisibleNode(final Node node, final ResolutionDescriptor resolutionDescriptor, final boolean rightmost) {
      if (node == null) {
        return null;
      }
      final var current = node.push();
      final var candidate = extremeVisibleNode(rightmost ? current.right : current.left, resolutionDescriptor, rightmost);
      if (candidate != null) {
        return candidate;
      }
      if (ContigHideType.SHOWN.equals(current.contigDescriptor.getPresenceAtResolution().get(resolutionDescriptor.getResolutionOrderInArray()))) {
        return current;
      }
      return extremeVisibleNode(rightmost ? current.left : current.right, resolutionDescriptor, rightmost);
    }

    public @NotNull Node leftmostVisibleNode(final @NotNull ResolutionDescriptor resolutionDescriptor) {
      return leftmostVisibleNode(this, resolutionDescriptor);
    }

    public @NotNull Node rightmostVisibleNode(final @NotNull ResolutionDescriptor resolutionDescriptor) {
      return rightmostVisibleNode(this, resolutionDescriptor);
    }


    public long getSubtreeLengthInUnits(final QueryLengthUnit units, final @NotNull ResolutionDescriptor resolutionDescriptor) {
      final int resolutionOrder = resolutionDescriptor.getResolutionOrderInArray();
      return switch (units) {
        case BASE_PAIRS -> this.subtreeLengthBins[0];
        case PIXELS -> this.subtreeLengthPixels[resolutionOrder];
        case BINS -> this.subtreeLengthBins[resolutionOrder];
      };
    }

    public Node push() {
      if (this.needsChangingDirection) {
        final Node newLeft;
        final Node newRight;
        if (this.left != null) {
          newRight = this.left.cloneBuilder().needsChangingDirection(!this.left.needsChangingDirection).build();
        } else {
          newRight = null;
        }

        if (this.right != null) {
          newLeft = this.right.cloneBuilder().needsChangingDirection(!this.right.needsChangingDirection).build();
        } else {
          newLeft = null;
        }

        return this.cloneBuilder().left(newLeft).right(newRight).needsChangingDirection(false).contigDirection(this.contigDirection.inverse()).build();
      }
      return this;
    }

    public Node updateSizes() {
      final var newSubtreeCount = 1 + ((this.left != null) ? this.left.subtreeCount : 0L) + ((this.right != null) ? this.right.subtreeCount : 0L);

      final var resolutionCount = this.subtreeLengthBins.length;

      final var newLengthBins = this.contigDescriptor.getLengthBinsAtResolution().clone();
      if (this.left != null) {
        for (int idx = 0; idx < resolutionCount; idx++) {
          newLengthBins[idx] += this.left.subtreeLengthBins[idx];
        }
      }
      if (this.right != null) {
        for (int idx = 0; idx < resolutionCount; idx++) {
          newLengthBins[idx] += this.right.subtreeLengthBins[idx];
        }
      }

      final long[] newLengthPixels = this.contigDescriptor.getLengthBinsAtResolution().clone();

      for (int resolutionOrder = 0; resolutionOrder < resolutionCount; resolutionOrder++) {
        if (!this.contigDescriptor.getPresenceAtResolution().get(resolutionOrder).equals(ContigHideType.SHOWN)) {
          newLengthPixels[resolutionOrder] = 0L;
        }
      }

      if (this.left != null) {
        for (int idx = 0; idx < resolutionCount; idx++) {
          newLengthPixels[idx] += this.left.subtreeLengthPixels[idx];
        }
      }
      if (this.right != null) {
        for (int idx = 0; idx < resolutionCount; idx++) {
          newLengthPixels[idx] += this.right.subtreeLengthPixels[idx];
        }
      }

      return this.cloneBuilder().subtreeCount(newSubtreeCount).subtreeLengthBins(newLengthBins).subtreeLengthPixels(newLengthPixels).build();
    }

    public ContigDirection getTrueDirection() {
      return (this.needsChangingDirection) ? this.contigDirection.inverse() : this.contigDirection;
    }

    public SplitResult splitByLength(final @NotNull ResolutionDescriptor resolutionDescriptor, final long k, final boolean includeEqualToTheLeft, final boolean excludeHiddenContigs) {
      return splitNodeByLength(resolutionDescriptor, this, k, includeEqualToTheLeft, excludeHiddenContigs);
    }

    public SplitResult splitByLength(final @NotNull ResolutionDescriptor resolutionDescriptor, final long k, final boolean includeEqualToTheLeft, final QueryLengthUnit units) {
      return splitNodeByLength(resolutionDescriptor, this, k, includeEqualToTheLeft, units);
    }

    public SplitResult splitByCount(final long k) {
      return splitNodeByCount(this, k);
    }

    public void traverse(final Consumer<Node> f) {
      traverseNode(this, f);
    }

    public ExposedSegment expose(final @NotNull ResolutionDescriptor resolution, final long startIncl, final long endExcl, final QueryLengthUnit units) {
      return exposeNodeByLength(this, resolution, startIncl, endExcl, units);
    }

    public NodeCloneBuilder cloneBuilder() {
      return new NodeCloneBuilder(this);
    }

    @Override
    public Iterator<Node> iterator() {
      final Node node = this;
      return new Iterator<Node>() {
        final boolean rightVisited = (right == null);
        boolean leftVisited = (left == null);
        boolean nodeVisited = false;

        @Override
        public boolean hasNext() {
          if (!leftVisited) {
            return leftIterator.hasNext();
          } else if (!nodeVisited) {
            return true;
          } else if (!rightVisited) {
            return rightIterator.hasNext();
          } else {
            return false;
          }
        }

        @Override
        public Node next() {
          if (!leftVisited) {
            assert (leftIterator != null) : "Cannot have leftVisited = false and no iterator";
            final var res = leftIterator.next();
            if (!leftIterator.hasNext()) {
              leftVisited = true;
            }
          } else if (!nodeVisited) {
            nodeVisited = true;
            return node;
          } else if (!rightVisited) {
            return rightIterator.next();
          }
          throw new NoSuchElementException();
        }

        final Iterator<Node> leftIterator = (left != null) ? left.iterator() : null;


        final Iterator<Node> rightIterator = (right != null) ? right.iterator() : null;
      };
    }

    public static class NodeCloneBuilder {
      private ContigDescriptor contigDescriptor;
      private long yPriority;
      private Node left;
      private Node right;
      private long subtreeCount;
      private long[] subtreeLengthBins;
      private long[] subtreeLengthPixels;
      private boolean needsChangingDirection;
      private ContigDirection contigDirection;

      public NodeCloneBuilder(final Node base) {
        this.contigDescriptor = base.contigDescriptor;
        this.yPriority = base.yPriority;
        this.left = base.left;
        this.right = base.right;
        this.subtreeCount = base.subtreeCount;
        this.subtreeLengthBins = base.subtreeLengthBins;
        this.subtreeLengthPixels = base.subtreeLengthPixels;
        this.needsChangingDirection = base.needsChangingDirection;
        this.contigDirection = base.contigDirection;
      }

      public NodeCloneBuilder contigDescriptor(final ContigDescriptor contigDescriptor) {
        this.contigDescriptor = contigDescriptor;
        return this;
      }

      public NodeCloneBuilder yPriority(final long yPriority) {
        this.yPriority = yPriority;
        return this;
      }

      public NodeCloneBuilder left(final Node left) {
        this.left = left;
        return this;
      }

      public NodeCloneBuilder right(final Node right) {
        this.right = right;
        return this;
      }

      public NodeCloneBuilder subtreeCount(final long subtreeCount) {
        this.subtreeCount = subtreeCount;
        return this;
      }

      public NodeCloneBuilder subtreeLengthBins(final long[] subtreeLengthBins) {
        this.subtreeLengthBins = subtreeLengthBins;
        return this;
      }

      public NodeCloneBuilder subtreeLengthPixels(final long[] subtreeLengthPixels) {
        this.subtreeLengthPixels = subtreeLengthPixels;
        return this;
      }

      public NodeCloneBuilder needsChangingDirection(final boolean needsChangingDirection) {
        this.needsChangingDirection = needsChangingDirection;
        return this;
      }

      public NodeCloneBuilder contigDirection(final ContigDirection contigDirection) {
        this.contigDirection = contigDirection;
        return this;
      }

      public Node build() {
        return new Node(this.contigDescriptor, this.yPriority, this.left, this.right, this.subtreeCount, this.subtreeLengthBins, this.subtreeLengthPixels, this.needsChangingDirection, this.contigDirection);
      }
    }

    public record ExposedSegment(Node less, Node segment, Node greater) {

    }

    public record SplitResult(Node left, Node right) {
    }
  }

  public record ContigTuple(ContigDescriptor descriptor, ContigDirection direction) {
  }
}
