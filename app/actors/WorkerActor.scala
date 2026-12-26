package actors

import org.apache.pekko.actor.*

object WorkerActor:
  def props: Props = Props[WorkerActor]()

  enum Command:
    case Calculate(a: Int, b: Int)
    case Crash

  enum Response:
    case Calculated(result: Int)
    case Failed(reason: String)


class WorkerActor extends Actor with ActorLogging:
  import WorkerActor.Command.*
  import WorkerActor.Response.*

  override def preStart(): Unit = log.info("Worker actor started")

  override def postStop(): Unit = log.info("Worker actor stopped")

  override def preRestart(reason: Throwable, message: Option[Any]): Unit =
    log.warning(s"Restarting worker: ${reason.getMessage}")
    super.preRestart(reason, message)

  override def receive: Receive =

    case Calculate(_, 0) =>
      sender() ! Failed("Division by zero")

    case Calculate(a, b) =>
      sender() ! Calculated(a / b)

    case Crash =>
      throw new IllegalStateException("Simulated worker failure")