/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.catalyst.parser.extensions

import org.antlr.v4.runtime._
import org.antlr.v4.runtime.atn.PredictionMode
import org.antlr.v4.runtime.misc.{Interval, ParseCancellationException}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.parser.{ParameterContext, ParseException, ParserInterface, SqlStatementSplitResult, TemporalIdentifier}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, StructType}

class LanceSparkSqlExtensionsParser(delegate: ParserInterface) extends ParserInterface {

  private lazy val astBuilder = new LanceSqlExtensionsAstBuilder(delegate)

  /**
   * Parse a string to a DataType.
   */
  override def parseDataType(sqlText: String): DataType = {
    delegate.parseDataType(sqlText)
  }

  /**
   * Parse a string to a raw DataType without CHAR/VARCHAR replacement.
   */
  def parseRawDataType(sqlText: String): DataType = throw new UnsupportedOperationException()

  /**
   * Parse a string to an Expression.
   */
  override def parseExpression(sqlText: String): Expression = {
    delegate.parseExpression(sqlText)
  }

  /**
   * Parse a string to a TableIdentifier.
   */
  override def parseTableIdentifier(sqlText: String): TableIdentifier = {
    delegate.parseTableIdentifier(sqlText)
  }

  /**
   * Parse a string to a FunctionIdentifier.
   */
  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier = {
    delegate.parseFunctionIdentifier(sqlText)
  }

  /**
   * Parse a string to a multi-part identifier.
   */
  override def parseMultipartIdentifier(sqlText: String): Seq[String] = {
    delegate.parseMultipartIdentifier(sqlText)
  }

  /**
   * Parse a table name that may carry an `@` time travel suffix, as `DataFrameReader.table` does.
   *
   * The `ParserInterface` default ignores the suffix, so `spark.read.table("t@v2")` fails to parse
   * unless this is delegated.
   */
  override def parseTemporalTableIdentifier(sqlText: String): TemporalIdentifier = {
    delegate.parseTemporalTableIdentifier(sqlText)
  }

  /**
   * Creates StructType for a given SQL string, which is a comma separated list of field
   * definitions which will preserve the correct Hive metadata.
   */
  override def parseTableSchema(sqlText: String): StructType = {
    delegate.parseTableSchema(sqlText)
  }

  /**
   * Parse a string to a LogicalPlan.
   */
  override def parsePlan(sqlText: String): LogicalPlan = {
    rejectStandardCreateIndex(sqlText)
    try {
      delegate.parsePlan(sqlText)
    } catch {
      // Preserve Spark's syntax error when the extension grammar does not match either.
      case e: ParseException => Option(parse(sqlText)).getOrElse(throw e)
    }
  }

  /**
   * Parse a string to a LogicalPlan, binding the parameters of a parameterized query.
   *
   * The `ParserInterface` default implementation forwards to `parsePlan` and drops the parameters,
   * so `sql(text, args)` loses them unless this is delegated explicitly. Lance's own extension
   * grammar has no parameter markers, so the fallback parses the statement without them, exactly
   * as `parsePlan` does.
   */
  override def parsePlanWithParameters(
      sqlText: String,
      parameterContext: ParameterContext): LogicalPlan = {
    rejectStandardCreateIndex(sqlText)
    try {
      delegate.parsePlanWithParameters(sqlText, parameterContext)
    } catch {
      // Preserve Spark's syntax error when the extension grammar does not match either.
      case e: ParseException => Option(parse(sqlText)).getOrElse(throw e)
    }
  }

  override def parseQuery(sqlText: String): LogicalPlan = {
    delegate.parseQuery(sqlText)
  }

  override def parseRoutineParam(sqlText: String): StructType = {
    delegate.parseRoutineParam(sqlText)
  }

  /**
   * Split a SQL string into `;`-terminated statements, as the `spark-sql` CLI does before running
   * them.
   */
  override def splitStatements(sqlText: String): SqlStatementSplitResult = {
    delegate.splitStatements(sqlText)
  }

  private def rejectStandardCreateIndex(sqlText: String): Unit = {
    if (sqlText.trim.toUpperCase.startsWith("CREATE INDEX")) {
      throw new UnsupportedOperationException(
        "Lance does not support standard CREATE INDEX syntax. " +
          "Use: ALTER TABLE <table> CREATE INDEX <name> USING <method> (<columns>)")
    }
  }

  protected def parse(command: String): LogicalPlan = {
    val lexer =
      new LanceSqlExtensionsLexer(new UpperCaseCharStream(CharStreams.fromString(command)))
    lexer.removeErrorListeners()

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new LanceSqlExtensionsParser(tokenStream)
    parser.removeErrorListeners()

    try {
      // first, try parsing with potentially faster SLL mode
      parser.getInterpreter.setPredictionMode(PredictionMode.SLL)
      astBuilder.visit(parser.singleStatement()).asInstanceOf[LogicalPlan]
    } catch {
      case _: ParseCancellationException =>
        // if we fail, parse with LL mode
        tokenStream.seek(0) // rewind input stream
        parser.reset()

        // Try Again.
        parser.getInterpreter.setPredictionMode(PredictionMode.LL)
        astBuilder.visit(parser.singleStatement()).asInstanceOf[LogicalPlan]
    }
  }
}

/* Copied from Apache Spark's to avoid dependency on Spark Internals */
class UpperCaseCharStream(wrapped: CodePointCharStream) extends CharStream {
  override def consume(): Unit = wrapped.consume

  override def getSourceName(): String = wrapped.getSourceName

  override def index(): Int = wrapped.index

  override def mark(): Int = wrapped.mark

  override def release(marker: Int): Unit = wrapped.release(marker)

  override def seek(where: Int): Unit = wrapped.seek(where)

  override def size(): Int = wrapped.size

  override def getText(interval: Interval): String = wrapped.getText(interval)

  // scalastyle:off
  override def LA(i: Int): Int = {
    val la = wrapped.LA(i)
    if (la == 0 || la == IntStream.EOF) la
    else Character.toUpperCase(la)
  }
  // scalastyle:on
}
