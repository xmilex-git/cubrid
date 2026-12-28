/*
 * Copyright (C) 2008 Search Solution Corporation.
 * Copyright (c) 2016 CUBRID Corporation.
 *
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 *
 * - Redistributions of source code must retain the above copyright notice,
 *   this list of conditions and the following disclaimer.
 *
 * - Redistributions in binary form must reproduce the above copyright notice,
 *   this list of conditions and the following disclaimer in the documentation
 *   and/or other materials provided with the distribution.
 *
 * - Neither the name of the <ORGANIZATION> nor the names of its contributors
 *   may be used to endorse or promote products derived from this software without
 *   specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
 * INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA,
 * OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY,
 * WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 */

package com.cubrid.jsp.value;

import com.cubrid.jsp.data.DBType;
import com.cubrid.jsp.exception.TypeMismatchException;
import com.cubrid.plcsql.predefined.sp.SpLib;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;

public class NumericValue extends Value {

    protected String getTypeName() {
        return TYPE_NAME_NUMERIC;
    }

    private BigDecimal value;
    public static final int DB_MAX_FIXED_NUMERIC_PRECISION = 38;
    public static final int DB_MIN_FIXED_NUMERIC_SCALE = -84;
    public static final int DB_MAX_FIXED_NUMERIC_SCALE = 127;

    public static final int DB_MAX_NUMERIC_PRECISION = 40;
    public static final int DB_MIN_NUMERIC_PRECISION = 1;
    public static final int DB_MAX_NUMERIC_SCALE = 252;
    public static final int DB_MIN_NUMERIC_SCALE = -214;

    // the digits before the decimal point of the greatest value and of the least one above 0, 1E-130
    private static final int MAX_WHOLE_DIGITS = 126;
    private static final int MIN_WHOLE_DIGITS = -129;

    public static final int DB_DEFAULT_NUMERIC_PRECISION = DB_MAX_NUMERIC_PRECISION;
    public static final int DB_DEFAULT_NUMERIC_SCALE = 0;

    public NumericValue(String value) {
        super();
        this.value = SpLib.convStringToNumeric(value);
        this.dbType = DBType.DB_NUMERIC;
    }

    public NumericValue(BigDecimal value) throws TypeMismatchException {
        super();
        if (value != null) {
            value = adjustPrecisionScale(value);
            if (value == null) {
                throw new TypeMismatchException("Data overflow on data type numeric");
            }
        }
        this.value = value;
        this.dbType = DBType.DB_NUMERIC;
    }

    public static class PrecisionScale {
        public final int precision;
        public final int scale;

        public PrecisionScale(int precision, int scale) {
            this.precision = precision;
            this.scale = scale;
        }
    }

    public static PrecisionScale calculatePrecisionScale(String valStr) {
        if (valStr == null) {
            assert (false);
            return null;
        }

        BigDecimal bd = new BigDecimal(valStr);
        int precision = bd.precision();
        int scale = bd.scale();

        if (precision > DB_MAX_NUMERIC_PRECISION) {
            scale -= (precision - DB_MAX_NUMERIC_PRECISION);
            precision = DB_MAX_NUMERIC_PRECISION;
        }

        return new PrecisionScale(precision, scale);
    }

    // the most digits of a value with so many before the decimal point, as numeric_max_digits () of
    // the server
    public static int maxDigits(int wholeDigits) {
        return DB_MAX_NUMERIC_PRECISION - (wholeDigits & 1);
    }

    // the value as the server stores it: rounded half up, 0 when it is too small, null when it is
    // too great
    public static BigDecimal adjustPrecisionScale(BigDecimal bd) {
        if (bd == null) {
            assert (false);
            return null;
        }
        if (bd.signum() == 0) {
            return bd;
        }

        int whole = bd.precision() - bd.scale();
        while (bd.precision() > maxDigits(whole)) {
            bd = bd.setScale(maxDigits(whole) - whole, RoundingMode.HALF_UP);
            whole = bd.precision() - bd.scale();
        }

        if (whole > MAX_WHOLE_DIGITS) {
            return null; // overflow
        }
        return whole < MIN_WHOLE_DIGITS ? BigDecimal.ZERO : bd;
    }

    @Override
    public byte toByte() throws TypeMismatchException {
        return SpLib.convNumericToByte(value);
    }

    @Override
    public short toShort() throws TypeMismatchException {
        return SpLib.convNumericToShort(value);
    }

    @Override
    public int toInt() throws TypeMismatchException {
        return SpLib.convNumericToInt(value);
    }

    @Override
    public long toLong() throws TypeMismatchException {
        return SpLib.convNumericToBigint(value);
    }

    @Override
    public float toFloat() throws TypeMismatchException {
        return SpLib.convNumericToFloat(value);
    }

    @Override
    public double toDouble() throws TypeMismatchException {
        return SpLib.convNumericToDouble(value);
    }

    @Override
    public Byte toByteObject() throws TypeMismatchException {
        return SpLib.convNumericToByte(value);
    }

    @Override
    public Short toShortObject() throws TypeMismatchException {
        return SpLib.convNumericToShort(value);
    }

    @Override
    public Integer toIntegerObject() throws TypeMismatchException {
        return SpLib.convNumericToInt(value);
    }

    @Override
    public Long toLongObject() throws TypeMismatchException {
        return SpLib.convNumericToBigint(value);
    }

    @Override
    public Float toFloatObject() throws TypeMismatchException {
        return SpLib.convNumericToFloat(value);
    }

    @Override
    public Double toDoubleObject() throws TypeMismatchException {
        return SpLib.convNumericToDouble(value);
    }

    @Override
    public BigDecimal toBigDecimal() throws TypeMismatchException {
        return value;
    }

    @Override
    public Object toObject() throws TypeMismatchException {
        return value;
    }

    @Override
    public Timestamp toTimestamp() throws TypeMismatchException {
        return SpLib.convNumericToTimestamp(value);
    }

    @Override
    public String toString() {
        return SpLib.convNumericToString(value);
    }
}
