package org.hongxi.boxship.storage;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * segment 文件名规则，与官方一致：20 位零填充的 base offset + 后缀。
 * 例如 base offset 为 0 的 segment 是 {@code 00000000000000000000.log}。
 */
public final class LogNames {

    public static final String LOG_SUFFIX = ".log";

    private static final Pattern FILE_NAME_PATTERN = Pattern.compile("^(\\d{20})(\\..+)$");

    private LogNames() {
    }

    public static String segmentFileName(long baseOffset) {
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be >= 0, got " + baseOffset);
        }
        return String.format("%020d%s", baseOffset, LOG_SUFFIX);
    }

    /** 是不是一个可识别的 segment 文件名（M1 只落 {@code .log}，索引在内存里重建）。 */
    public static boolean isLogFile(String fileName) {
        Matcher matcher = FILE_NAME_PATTERN.matcher(fileName);
        return matcher.matches() && LOG_SUFFIX.equals(matcher.group(2));
    }

    public static long offsetFromFileName(String fileName) {
        Matcher matcher = FILE_NAME_PATTERN.matcher(fileName);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Not a valid log segment file name: " + fileName);
        }
        return Long.parseLong(matcher.group(1));
    }
}
