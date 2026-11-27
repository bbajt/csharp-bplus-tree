using ByTech.BPlusTree.Core.Api;
using ByTech.BPlusTree.Core.Nodes;
using FluentAssertions;
using Xunit;

namespace ByTech.BPlusTree.Core.Tests.Integration;

/// <summary>
/// M18 Phase A — regression for docs/issues/2026-11-27-insert-with-smaller-value-silently-noops-in-large-batch.md.
/// Inside a transaction, overwriting an existing key with a value of a DIFFERENT serialized size
/// goes through LeafNode.TryInsert's remove+re-insert path. On a leaf full of orphaned cells that
/// call returns false; InsertInTransaction / TryUpdateInTransaction ignored the result, so the
/// write was silently dropped while Commit() succeeded.
/// </summary>
public sealed class TxUpsertSizeChangeTests : IDisposable
{
    private readonly string _dbPath  = Path.Combine(Path.GetTempPath(), $"txupsert-{Guid.NewGuid():N}.db");
    private readonly string _walPath = Path.Combine(Path.GetTempPath(), $"txupsert-{Guid.NewGuid():N}.wal");

    public void Dispose()
    {
        try { File.Delete(_dbPath); }  catch { }
        try { File.Delete(_walPath); } catch { }
    }

    private BPlusTree<int, byte[]> OpenTree() =>
        BPlusTree<int, byte[]>.Open(
            new BPlusTreeOptions
            {
                DataFilePath        = _dbPath,
                WalFilePath         = _walPath,
                PageSize            = 4096,
                BufferPoolCapacity  = 256,
                CheckpointThreshold = 64,
                SyncMode            = WalSyncMode.Synchronous,
            },
            Int32Serializer.Instance, ByteArraySerializer.Instance);

    private static byte[] Payload(int key, int round, int size)
    {
        var b = new byte[size];
        for (int i = 0; i < size; i++) b[i] = (byte)(key * 31 + round * 7 + i);
        return b;
    }

    private const int KeyCount = 60;

    private static void Seed(BPlusTree<int, byte[]> tree)
    {
        using var tx = tree.BeginTransaction();
        for (int k = 0; k < KeyCount; k++) tx.Insert(k, Payload(k, 0, 30));
        tx.Commit();
    }

    private static void AssertAll(BPlusTree<int, byte[]> tree, Func<int, byte[]> expected)
    {
        tree.Count.Should().Be(KeyCount);
        for (int k = 0; k < KeyCount; k++)
        {
            tree.TryGet(k, out var v).Should().BeTrue($"key {k} must exist");
            v.Should().Equal(expected(k), $"key {k} must hold the last committed value");
        }
        var validation = tree.Validate();
        validation.IsValid.Should().BeTrue(string.Join("; ", validation.Errors));
    }

    /// <summary>Exact shape from the issue: history of 30-byte overwrites, then a 13-byte "tombstone" batch.</summary>
    [Fact]
    public void Insert_ShrinkingOverwrite_AfterHistory_InLargeBatch_Persists()
    {
        const int rounds = 6;
        using (var tree = OpenTree())
        {
            Seed(tree);
            for (int r = 1; r <= rounds; r++)
            {
                using var tx = tree.BeginTransaction();
                for (int k = 0; k < KeyCount; k++) tx.Insert(k, Payload(k, r, 30 + (r % 2)));
                tx.Commit();
            }

            using (var tx = tree.BeginTransaction())
            {
                for (int k = 0; k < KeyCount; k++) tx.Insert(k, Payload(k, 99, 13));
                tx.Commit();
            }

            AssertAll(tree, k => Payload(k, 99, 13));
        }

        using var reopened = OpenTree();
        AssertAll(reopened, k => Payload(k, 99, 13));
    }

    /// <summary>Repeated size-changing overwrites of the same keys within ONE transaction (shadow leaf reused).</summary>
    [Theory]
    [InlineData(true)]   // shrinking / alternating
    [InlineData(false)]  // growing
    public void Insert_SizeChangingOverwrites_WithinOneTransaction_Persist(bool shrinking)
    {
        const int rounds = 10;
        int SizeFor(int r) => shrinking ? (r % 2 == 0 ? 30 : 13) : 20 + r * 4;

        using (var tree = OpenTree())
        {
            Seed(tree);
            using (var tx = tree.BeginTransaction())
            {
                for (int r = 1; r <= rounds; r++)
                    for (int k = 0; k < KeyCount; k++)
                        tx.Insert(k, Payload(k, r, SizeFor(r)));
                tx.Commit();
            }

            AssertAll(tree, k => Payload(k, rounds, SizeFor(rounds)));
        }

        using var reopened = OpenTree();
        AssertAll(reopened, k => Payload(k, rounds, SizeFor(rounds)));
    }

    /// <summary>Same as above via ITransaction.TryUpdate (TryUpdateInTransaction path).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TryUpdate_SizeChangingOverwrites_WithinOneTransaction_Persist(bool shrinking)
    {
        const int rounds = 10;
        int SizeFor(int r) => shrinking ? (r % 2 == 0 ? 30 : 13) : 20 + r * 4;

        using (var tree = OpenTree())
        {
            Seed(tree);
            using (var tx = tree.BeginTransaction())
            {
                for (int r = 1; r <= rounds; r++)
                    for (int k = 0; k < KeyCount; k++)
                        tx.TryUpdate(k, Payload(k, r, SizeFor(r))).Should().BeTrue();
                tx.Commit();
            }

            AssertAll(tree, k => Payload(k, rounds, SizeFor(rounds)));
        }

        using var reopened = OpenTree();
        AssertAll(reopened, k => Payload(k, rounds, SizeFor(rounds)));
    }

    /// <summary>
    /// M18 Phase B — leaf-chain integrity: a CoW update of a non-leftmost leaf must repair the
    /// left sibling's NextLeafPageId (Validate walks the leaf chain). Same-size values isolate
    /// this from the size-change bug.
    /// </summary>
    [Theory]
    [InlineData(false)]  // auto-commit TryUpdate with a snapshot held → CoW path
    [InlineData(true)]   // ITransaction.TryUpdate → TryUpdateInTransaction
    public void TryUpdate_CoW_MultiLeaf_KeepsLeafChainIntact(bool inTransaction)
    {
        const int keys = 400;
        using var tree = OpenTree();
        using (var tx = tree.BeginTransaction())
        {
            for (int k = 0; k < keys; k++) tx.Insert(k, Payload(k, 0, 30));
            tx.Commit();
        }

        if (inTransaction)
        {
            using var tx = tree.BeginTransaction();
            for (int k = 0; k < keys; k++) tx.TryUpdate(k, Payload(k, 1, 30)).Should().BeTrue();
            tx.Commit();
        }
        else
        {
            using var snapshot = tree.BeginSnapshot();
            for (int k = 0; k < keys; k++) tree.TryUpdate(k, Payload(k, 1, 30)).Should().BeTrue();
        }

        tree.Count.Should().Be(keys);
        tree.Scan(0, keys - 1).Count().Should().Be(keys);
        var validation = tree.Validate();
        validation.IsValid.Should().BeTrue(string.Join("; ", validation.Errors));
    }

    /// <summary>
    /// M18 Phase B — auto-commit BPlusTree.TryUpdate (TreeEngine.Update). Without a snapshot the
    /// in-place path runs; with a snapshot held open the CoW path runs.
    /// </summary>
    [Theory]
    [InlineData(true,  false)]
    [InlineData(false, false)]
    [InlineData(true,  true)]
    [InlineData(false, true)]
    public void AutoCommit_TryUpdate_SizeChangingOverwrites_Persist(bool shrinking, bool holdSnapshot)
    {
        const int rounds = 10;
        int SizeFor(int r) => shrinking ? (r % 2 == 0 ? 30 : 13) : 20 + r * 4;

        using (var tree = OpenTree())
        {
            Seed(tree);
            using (var snapshot = holdSnapshot ? tree.BeginSnapshot() : null)
            {
                for (int r = 1; r <= rounds; r++)
                    for (int k = 0; k < KeyCount; k++)
                        tree.TryUpdate(k, Payload(k, r, SizeFor(r))).Should().BeTrue();
            }

            AssertAll(tree, k => Payload(k, rounds, SizeFor(rounds)));
        }

        using var reopened = OpenTree();
        AssertAll(reopened, k => Payload(k, rounds, SizeFor(rounds)));
    }
}
