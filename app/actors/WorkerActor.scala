package actors
import org.apache.pekko.actor.{Actor, ActorLogging, Props}
object WorkerActor {
  def props: Props = Props[WorkerActor]()

  case class Calculate(a: Int, b: Int)

  sealed trait Response
  case class Calculated(result: Int) extends Response
  case class CalculationFailed(reason: String) extends Response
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

  case Calculate(_, 0) =>
    sender() ! CalculationFailed("Division by zero")

  case Calculate(a, b) =>
    sender() ! Calculated(a / b)
  }
}
