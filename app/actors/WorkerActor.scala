package actors
import akka.actor.{Actor, ActorLogging, Props}
object WorkerActor {
  def props: Props = Props[WorkerActor]()
  case class Calculate(a: Int, b: Int)
  case class Calculated(result: Int)
}
class WorkerActor extends Actor with ActorLogging {
  import WorkerActor._
  override def preStart(): Unit = log.info("Worker started")
  override def postStop(): Unit = log.info("Worker stopped")
  override def preRestart(reason: Throwable, message: Option[Any]): Unit = {
    log.warning(s"Restarting worker: ${reason.getMessage}")
    super.preRestart(reason, message)
  }
  override def receive: Receive = {
    case Calculate(a, b) =>
      // Deliberate failure for b == 0 demonstrates supervision.
      sender() ! Calculated(a / b)
  }
}
