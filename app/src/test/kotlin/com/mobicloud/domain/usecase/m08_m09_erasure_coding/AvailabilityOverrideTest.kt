package com.mobicloud.domain.usecase.m08_m09_erasure_coding

import android.util.Log
import com.mobicloud.data.instrumentation.ExperimentCommandReceiver
import com.mobicloud.domain.models.DiscoverySource
import com.mobicloud.domain.models.NodeIdentity
import com.mobicloud.domain.models.Peer
import com.mobicloud.domain.repository.PeerRepository
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkStatic
import io.mockk.unmockkStatic
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import kotlin.random.Random

/**
 * Forçage de disponibilité sur banc (R1-5) : fait parcourir les paliers de parité avec des
 * téléphones toujours allumés.
 */
class AvailabilityOverrideTest {

    private val now = 1_800_000_000_000L
    private val estimator = PeerAvailabilityEstimator()

    private val hostIds = (1..6).map { "%016x".format(0x3f2a9c0100000000L + it) }

    @Before
    fun setUp() {
        mockkStatic(Log::class)
        every { Log.i(any(), any()) } returns 0
        every { Log.e(any(), any()) } returns 0
    }

    @After
    fun tearDown() = unmockkStatic(Log::class)

    private fun peer(id: String) = Peer(
        identity = NodeIdentity(id, ByteArray(65), reliabilityScore = 0.9f),
        lastSeenTimestampMs = now,
        source = DiscoverySource.LAN_MULTICAST,
        ipAddress = "192.168.1.1",
        port = 9000,
        isActive = true,
        freeStorageBytes = 1_000_000_000L
    )

    // ── AvailabilityOverride ────────────────────────────────────────────────

    @Test
    fun `préfixe prioritaire sur la valeur par défaut, sinon estimation observée`() {
        val o = AvailabilityOverride.parse("3f2a9c01=0.6; abcdef12:0.95", default = 0.7)
        assertEquals(0.6, o.valueFor("3f2a9c0100000001")!!, 0.0)
        assertEquals(0.95, o.valueFor("abcdef1299999999")!!, 0.0)
        assertEquals(0.7, o.valueFor("0000000000000000")!!, 0.0)
        assertNull(AvailabilityOverride.parse("3f2a9c01=0.6", null).valueFor("0000000000000000"))
    }

    @Test
    fun `spécifications invalides refusées`() {
        for ((spec, def) in listOf(
            "3f2a=0.6" to null,               // préfixe trop court
            "3F2A9C01=0.6" to null,           // pris tel quel en minuscules : accepté, voir plus bas
            "zzzzzzzz=0.6" to null,           // pas hexadécimal
            "3f2a9c01=1.0" to null,           // au-dessus du plafond 0,99
            "3f2a9c01=-0.1" to null,
            "3f2a9c01=abc" to null,
            "3f2a9c01" to null,
            "" to null                        // forçage vide
        )) {
            if (spec == "3F2A9C01=0.6") {
                assertEquals(0.6, AvailabilityOverride.parse(spec, def).valueFor("3f2a9c01ffffffff")!!, 0.0)
                continue
            }
            assertThrows(spec, IllegalArgumentException::class.java) { AvailabilityOverride.parse(spec, def) }
        }
        assertThrows(IllegalArgumentException::class.java) { AvailabilityOverride.parse(null, 2.0) }
    }

    // ── Estimateur ───────────────────────────────────────────────────────────

    @Test
    fun `l estimateur renvoie la valeur forcée puis revient à l observé`() {
        val id = hostIds[0]
        repeat(50) { estimator.observe(listOf(peer(id)), now + it * PeerAvailabilityEstimator.SAMPLE_PERIOD_MS) }
        val observed = estimator.availability(id, now)
        assertTrue(observed > 0.9)

        estimator.forceAvailability(AvailabilityOverride(default = 0.6))
        assertEquals(0.6, estimator.availability(id, now), 0.0)

        estimator.clearForcedAvailability()
        assertEquals(observed, estimator.availability(id, now), 0.0)
    }

    // ── Commande adb (sans Android) ─────────────────────────────────────────

    @Test
    fun `commande FORCE puis CLEAR`() {
        val r = ExperimentCommandReceiver.handleAvailability(
            estimator, ExperimentCommandReceiver.ACTION_FORCE_AVAILABILITY, "3f2a9c01=0.8", " 0.95 "
        )
        assertTrue(r.isSuccess)
        assertEquals(0.8, estimator.availability(hostIds[0], now), 0.0)
        assertEquals(0.95, estimator.availability("0000000000000000", now), 0.0)

        ExperimentCommandReceiver.handleAvailability(
            estimator, ExperimentCommandReceiver.ACTION_CLEAR_AVAILABILITY, null, null
        )
        assertNull(estimator.forcedAvailability())
    }

    @Test
    fun `commande invalide - le forçage précédent est conservé`() {
        estimator.forceAvailability(AvailabilityOverride(default = 0.9))
        val r = ExperimentCommandReceiver.handleAvailability(
            estimator, ExperimentCommandReceiver.ACTION_FORCE_AVAILABILITY, "3f2a9c01=1.5", null
        )
        assertTrue(r.isFailure)
        assertEquals(0.9, estimator.forcedAvailability()!!.default!!, 0.0)
        assertTrue(ExperimentCommandReceiver.handleAvailability(estimator, ExperimentCommandReceiver.ACTION_FORCE_AVAILABILITY, null, "x").isFailure)
    }

    // ── Bout en bout : paliers de parité sur le banc (1 émetteur, 6 hôtes, k = 2) ──

    @Test
    fun `les valeurs forcées font parcourir les paliers m = 2 à 4`() = runTest {
        val repo = mockk<PeerRepository>()
        every { repo.peers } returns MutableStateFlow(hostIds.map(::peer))
        val select = SelectOptimalPeersUseCase(repo, estimator).apply {
            random = Random(7)
            clockMs = { now }
        }

        // 0.99 suffirait avec m = 1, mais le plancher ParityPolicy.DEFAULT_MIN_PARITY impose m = 2.
        val expected = listOf(0.99 to 2, 0.95 to 2, 0.90 to 3, 0.80 to 4)
        for ((p, m) in expected) {
            estimator.forceAvailability(AvailabilityOverride(default = p))
            val r = select(fileSizeBytes = 1_000_000L, baseK = 2).getOrThrow()
            assertEquals("disponibilité forcée $p", m, r.params.n)  // n = nombre de fragments de parité
            assertEquals("p=$p", p != 0.80, r.availabilityTargetMet)
        }

        // Un hôte faible désigné par son préfixe : il n'est retenu qu'en dernier recours.
        estimator.forceAvailability(AvailabilityOverride.parse("${hostIds[0].take(8)}${hostIds[0].substring(8)}=0.3", 0.99))
        val r = select(fileSizeBytes = 1_000_000L, baseK = 2).getOrThrow()
        assertFalse(hostIds[0] in r.selectedPeers.map { it.identity.nodeId })
    }
}
