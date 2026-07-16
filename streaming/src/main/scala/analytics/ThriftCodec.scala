package analytics

import analytics.event.Event
import com.twitter.scrooge.CompactThriftSerializer

/** Decodes the Thrift-compact-serialized bytes produced by the Python
  * producer back into Scrooge-generated `Event` structs.
  *
  * Apache Thrift's own Scala codegen is effectively unmaintained, so this
  * project uses Twitter's Scrooge (via the sbt-scrooge plugin) to generate
  * idiomatic, immutable Scala case classes from thrift/event.thrift. The
  * Python side uses the stock Thrift Python bindings with TCompactProtocol,
  * so we mirror that with Scrooge's CompactThriftSerializer here.
  */
object ThriftCodec extends Serializable {

  @transient private lazy val serializer: CompactThriftSerializer[Event] =
    new CompactThriftSerializer[Event] {
      override def codec = Event
    }

  def decodeEvent(bytes: Array[Byte]): Event =
    serializer.fromBytes(bytes)

  /** Returns None instead of throwing on malformed/poison records so a
    * single bad message can't kill the streaming query. */
  def safeDecodeEvent(bytes: Array[Byte]): Option[Event] =
    try Some(decodeEvent(bytes))
    catch { case _: Throwable => None }
}
