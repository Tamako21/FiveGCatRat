package io.github.tamako21.fivegcatrat

import org.junit.Assert.*
import org.junit.Test

class BarringInfoParserTest {

    @Test
    fun testParse_AllNone_NormalCondition() {
        // 全て NONE の通常のダンプ文字列 (実機からのコピペ)
        val dump = """
            mBarringInfo=BarringInfo {mCellIdentity=CellIdentityLte:{ mCi=[****] }, mBarringServiceInfos={3=BarringServiceInfo {mBarringType=NONE, mIsConditionallyBarred=false, mConditionalBarringFactor=0, mConditionalBarringTimeSeconds=0}, 4=BarringServiceInfo {mBarringType=NONE, mIsConditionallyBarred=false, mConditionalBarringFactor=0, mConditionalBarringTimeSeconds=0}, 6=BarringServiceInfo {mBarringType=NONE, mIsConditionallyBarred=false, mConditionalBarringFactor=0, mConditionalBarringTimeSeconds=0}}}
        """.trimIndent()

        val results = BarringInfoParser.parse(dump)

        assertEquals(3, results.size)
        // MO_DATA (4) がNONEであることを確認
        val dataService = results.find { it.serviceType == 4 }
        assertNotNull(dataService)
        assertFalse(dataService!!.isBarred)
        assertEquals("NONE", dataService.barringType)
    }

    @Test
    fun testParse_Restricted_MockData() {
        // 災害時や混雑時を想定したモックデータ
        // Data(4) が CONDITIONAL (確率50%, 待機10秒)
        // VoLTE(6) が UNCONDITIONAL (全規制)
        val dump = """
            mBarringInfo=BarringInfo {mCellIdentity=null, mBarringServiceInfos={4=BarringServiceInfo {mBarringType=CONDITIONAL, mIsConditionallyBarred=true, mConditionalBarringFactor=50, mConditionalBarringTimeSeconds=10}, 6=BarringServiceInfo {mBarringType=UNCONDITIONAL, mIsConditionallyBarred=false, mConditionalBarringFactor=0, mConditionalBarringTimeSeconds=0}}}
        """.trimIndent()

        val results = BarringInfoParser.parse(dump)
        assertEquals(2, results.size)

        // Data の検証
        val dataService = results.find { it.serviceType == 4 }
        assertTrue(dataService!!.isBarred)
        assertEquals("CONDITIONAL", dataService.barringType)
        assertEquals(true, dataService.isConditionallyBarred)
        assertEquals(50, dataService.factor)
        assertEquals(10, dataService.timeSeconds)

        // VoLTE の検証
        val voiceService = results.find { it.serviceType == 6 }
        assertTrue(voiceService!!.isBarred)
        assertEquals("UNCONDITIONAL", voiceService.barringType)
    }

    @Test
    fun testParse_NoBarringInfo_ReturnsEmpty() {
        // mBarringInfo 自体が存在しない、または権限不足で空のダンプ
        val dump = """
            mServiceState={mVoiceRegState=0(IN_SERVICE)}
            mSignalStrength=SignalStrength:{...}
        """.trimIndent()

        val results = BarringInfoParser.parse(dump)
        assertTrue(results.isEmpty())
    }
}