package io.github.tamako21.fivegcatrat

// サービスごとの規制情報を保持するデータクラス
data class BarringServiceInfo(
    val serviceType: Int,             // 3: MO_SIGNALLING, 4: MO_DATA, 6: MMTEL_VOICE 等
    val barringType: String,          // "NONE", "CONDITIONAL", "UNCONDITIONAL" 等
    val isConditionallyBarred: Boolean,
    val factor: Int,                  // 規制確率 (例: 50 = 50%)
    val timeSeconds: Int              // 待機秒数
) {
    // UI表示などで「規制中かどうか」を判定する
    val isBarred: Boolean
        get() = barringType != "NONE" || isConditionallyBarred

    // サービス番号変換
    val serviceName: String
        get() = when (serviceType) {
            3 -> "Signalling"
            4 -> "Data"
            6 -> "VoLTE(Voice)"
            7 -> "VoLTE(Video)"
            8 -> "SMS"
            1001 -> "Emergency"
            1002 -> "Emergency(SMS)"
            else -> "Unknown($serviceType)"
        }
}

object BarringInfoParser {
    // mBarringServiceInfos={ ... } の中身を抜く正規表現
    private val BARRING_BLOCK_REGEX = Regex("""mBarringServiceInfos=\{(.*?)\}\}""")

    // 各サービスの詳細を抜く正規表現
    private val SERVICE_INFO_REGEX = Regex("""(\d+)=BarringServiceInfo\s*\{mBarringType=([^,]+),\s*mIsConditionallyBarred=(true|false),\s*mConditionalBarringFactor=(\d+),\s*mConditionalBarringTimeSeconds=(\d+)\}""")

    // 監視対象のサービス番号リスト
    private val TARGET_SERVICES = setOf(3, 4, 6, 7, 8, 1001, 1002)

    /**
     * 該当SIMの dumpsys 文字列から BarringInfo を抽出する
     * @param simBlockDump 対象SIMのダンプ文字列 (Phone Id=... のブロック)
     * @return 監視対象サービスの規制リスト。見つからない場合は空リスト。
     */
    fun parse(simBlockDump: String): List<BarringServiceInfo> {
        val blockMatch = BARRING_BLOCK_REGEX.find(simBlockDump) ?: return emptyList()
        val blockContent = blockMatch.groupValues[1]

        val results = mutableListOf<BarringServiceInfo>()
        val matches = SERVICE_INFO_REGEX.findAll(blockContent)

        for (match in matches) {
            val type = match.groupValues[1].toIntOrNull() ?: continue

            if (type in TARGET_SERVICES) {
                results.add(
                    BarringServiceInfo(
                        serviceType = type,
                        barringType = match.groupValues[2].trim(),
                        isConditionallyBarred = match.groupValues[3].toBoolean(),
                        factor = match.groupValues[4].toIntOrNull() ?: 0,
                        timeSeconds = match.groupValues[5].toIntOrNull() ?: 0
                    )
                )
            }
        }
        return results
    }
}