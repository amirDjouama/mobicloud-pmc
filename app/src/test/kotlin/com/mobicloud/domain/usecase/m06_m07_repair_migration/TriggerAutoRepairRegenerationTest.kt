package com.mobicloud.domain.usecase.m06_m07_repair_migration

import com.mobicloud.domain.models.DhtEntry
import com.mobicloud.domain.models.DiscoverySource
import com.mobicloud.domain.models.NodeIdentity
import com.mobicloud.domain.models.Peer
import com.mobicloud.domain.repository.DhtRepository
import com.mobicloud.domain.repository.NetworkEventRepository
import com.mobicloud.domain.repository.PeerRepository
import com.mobicloud.domain.repository.SecurityRepository
import com.mobicloud.domain.usecase.experiments.ProtocolEventRecorder
import com.mobicloud.domain.usecase.experiments.ProtocolEventType
import com.mobicloud.domain.usecase.m03_m04_gossip_heartbeat.GossipSyncUseCase
import io.mockk.Runs
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.just
import io.mockk.mockk
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Test

/**
 * Branchement de la réparation sans clé dans le scan du Super-Pair : un bloc sans hôte actif
 * est régénéré (circuit fermé), différé (circuit ouvert, churn massif) ou retenté après échec.
 */
class TriggerAutoRepairRegenerationTest {

    private val self = NodeIdentity("self".repeat(16), byteArrayOf(1))
    private val gone = NodeIdentity("gone".repeat(16), byteArrayOf(2))
    private val other = NodeIdentity("othr".repeat(16), byteArrayOf(3))
    private val lostBlock = "a".repeat(64)

    private val peers = MutableStateFlow<List<Peer>>(emptyList())
    private val circuitOpen = MutableStateFlow(false)
    private val events = mutableListOf<ProtocolEventType>()
    private lateinit var dht: DhtRepository
    private lateinit var regenerator: LostBlockRegenerator
    private lateinit var useCase: TriggerAutoRepairUseCase
    private var now = 1_000_000L

    private fun peer(id: NodeIdentity, active: Boolean = true, sp: Boolean = false) =
        Peer(id, 0L, DiscoverySource.REMOTE_FIREBASE, "10.0.0.1", 9000, isActive = active, isSuperPair = sp)

    @Before
    fun setUp() {
        dht = mockk()
        coEvery { dht.findByNodeId(gone.nodeId) } returns Result.success(listOf(DhtEntry(lostBlock, gone.nodeId, "10.0.0.2", 9000, 1L)))
        coEvery { dht.findByNodeId(neq(gone.nodeId)) } returns Result.success(emptyList())
        coEvery { dht.findHostNodeIdsByBlockId(lostBlock) } returns Result.success(listOf(gone.nodeId))
        coEvery { dht.deleteByNodeId(any()) } returns Result.success(Unit)

        regenerator = mockk()
        every { regenerator.knows(lostBlock) } returns true

        val peerRepository = mockk<PeerRepository> { every { this@mockk.peers } returns this@TriggerAutoRepairRegenerationTest.peers }
        val security = mockk<SecurityRepository> { coEvery { getIdentity() } returns Result.success(self) }
        val breaker = mockk<CircuitBreakerUseCase> { every { isCircuitOpen } returns circuitOpen }
        val gossip = mockk<GossipSyncUseCase> { coEvery { runGossipCycle() } returns Result.success(Unit) }
        val net = mockk<NetworkEventRepository> { every { pushEvent(any()) } just Runs }
        val recorder = object : ProtocolEventRecorder {
            override fun record(type: ProtocolEventType, value: Double, detail: String) { events += type }
        }
        useCase = TriggerAutoRepairUseCase(
            peerRepository, dht, security, mockk(relaxed = true), gossip, breaker,
            mockk(relaxed = true), net, recorder, regenerator
        )
        useCase.clockMs = { now }
        peers.value = listOf(peer(self, sp = true), peer(other), peer(gone, active = false))
    }

    @Test
    fun `circuit closed - the lost block is regenerated and the departed node purged`() = runTest {
        coEvery { regenerator.regenerate(lostBlock, any(), self.nodeId) } returns RegenerationOutcome.Regenerated(other.nodeId)

        useCase.scanAndRepair()

        assertEquals(listOf(ProtocolEventType.REPAIR_REGENERATED), events)
        coVerify(exactly = 1) { dht.deleteByNodeId(gone.nodeId) }
    }

    @Test
    fun `circuit open - regeneration is deferred, logged once, and the DHT kept`() = runTest {
        circuitOpen.value = true

        useCase.scanAndRepair()
        useCase.scanAndRepair()

        assertEquals(listOf(ProtocolEventType.REPAIR_BUFFERED), events)
        coVerify(exactly = 0) { regenerator.regenerate(any(), any(), any()) }
        coVerify(exactly = 0) { dht.deleteByNodeId(any()) }

        // Fermeture du circuit, l'hôte n'est pas revenu : la régénération part.
        circuitOpen.value = false
        coEvery { regenerator.regenerate(lostBlock, any(), self.nodeId) } returns RegenerationOutcome.Regenerated(other.nodeId)
        useCase.scanAndRepair()
        assertEquals(ProtocolEventType.REPAIR_REGENERATED, events.last())
    }

    /**
     * Scénario A du 2026-12-20 : le 1er départ est vu circuit fermé, les 2 suivants ouvrent le
     * circuit pendant que le scan tourne. Les blocs restants doivent être différés, pas réparés.
     */
    @Test
    fun `a circuit opened during the scan defers the remaining blocks and keeps the DHT`() = runTest {
        val second = "b".repeat(64)
        coEvery { dht.findByNodeId(gone.nodeId) } returns Result.success(listOf(
            DhtEntry(lostBlock, gone.nodeId, "10.0.0.2", 9000, 1L),
            DhtEntry(second, gone.nodeId, "10.0.0.2", 9000, 1L)
        ))
        coEvery { dht.findHostNodeIdsByBlockId(second) } returns Result.success(listOf(gone.nodeId))
        every { regenerator.knows(second) } returns true
        coEvery { regenerator.regenerate(lostBlock, any(), self.nodeId) } coAnswers {
            circuitOpen.value = true
            RegenerationOutcome.Failed("3/4 fragments joignables")
        }

        useCase.scanAndRepair()

        coVerify(exactly = 0) { regenerator.regenerate(second, any(), any()) }
        assertEquals(listOf(ProtocolEventType.REPAIR_REGEN_FAILED, ProtocolEventType.REPAIR_BUFFERED), events)
        coVerify(exactly = 0) { dht.deleteByNodeId(any()) }
    }

    @Test
    fun `a transient failure keeps the DHT entries and retries after the backoff`() = runTest {
        coEvery { regenerator.regenerate(lostBlock, any(), self.nodeId) } returns RegenerationOutcome.Failed("3/4 fragments joignables")

        useCase.scanAndRepair()
        now += 10_000
        useCase.scanAndRepair() // dans le backoff : pas de nouvel essai
        coVerify(exactly = 1) { regenerator.regenerate(any(), any(), any()) }
        coVerify(exactly = 0) { dht.deleteByNodeId(any()) }

        now += TriggerAutoRepairUseCase.REGEN_RETRY_MS
        useCase.scanAndRepair()
        coVerify(exactly = 2) { regenerator.regenerate(any(), any(), any()) }
        assertEquals(listOf(ProtocolEventType.REPAIR_REGEN_FAILED, ProtocolEventType.REPAIR_REGEN_FAILED), events)
    }

    @Test
    fun `without a manifest the block is reported lost and nothing is attempted`() = runTest {
        every { regenerator.knows(lostBlock) } returns false

        useCase.scanAndRepair()

        coVerify(exactly = 0) { regenerator.regenerate(any(), any(), any()) }
        coVerify(exactly = 1) { dht.deleteByNodeId(gone.nodeId) }
        assertEquals(emptyList<ProtocolEventType>(), events)
    }
}
