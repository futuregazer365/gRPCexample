#include "QT_grpc_callbackserver.h"
#include <QTimer>
#include <QDebug>
#include <QThread>
QT_grpc_callbackserver* mainWindowPtr =
    nullptr;  // 全局指针声明，单读单写无需加锁

QT_grpc_callbackserver::QT_grpc_callbackserver(QWidget *parent)
    : QMainWindow(parent),
    ui(new Ui::QT_grpc_callbackserverClass())
{
    ui->setupUi(this);
    connect(ui->spinBox, &QSpinBox::valueChanged, this,
          &QT_grpc_callbackserver::on_receive_qspinbox_valueChanged);
    connect(ui->pushButton, &QPushButton::clicked, this,
            &QT_grpc_callbackserver::on_shutdownButton_clicked);
    connect(this, &QT_grpc_callbackserver::serverShutdownComplete, [this]() {
        ui->textEdit->append("Server shutdown complete.");
        ui->pushButton->setEnabled(true);
    });

    mainWindowPtr = this;  // 初始化全局指针
    runServer();
    runMonitor(); 
    // 将worker移动到线程
    //m_worker->moveToThread(m_workerThread);
    // 启动线程并开始监视
    //m_workerThread->start();
    //QMetaObject::invokeMethod(m_worker, "startMonitoring",
                              //Q_ARG(int, 50));  // 50ms间隔

    //m_workerThread = QThread::create([this]() 
    //{
    //  auto spinBoxValueGetter = [this]() -> int64_t {
    //    return static_cast<int64_t>(ui->spinBox->value());
    //  };
    //  auto monitorWorker = new MonitorWorker(spinBoxValueGetter, this);
    //  m_worker = new MonitorWorker(spinBoxValueGetter, this);
    //  QMetaObject::invokeMethod(m_worker, "startMonitoring",
    //                            Q_ARG(int, 50));  // 50ms间隔
    //  m_workerThread->start();
    //});
}

QT_grpc_callbackserver::~QT_grpc_callbackserver()
{
    serverThread->quit();
    stopMonitoring();
    delete ui; 
}

void QT_grpc_callbackserver::stopMonitoring() {
  if (m_worker) {
    m_worker->stopMonitoring();
  }
  if (m_workerThread && m_workerThread->isRunning()) {
    m_workerThread->quit();
    m_workerThread->wait();  // 等待线程结束
  }
}

void QT_grpc_callbackserver::onValueChanged(int64_t oldValue,
                                            int64_t newValue) {
  qDebug() << "Value changed from" << oldValue << "to" << newValue;
  // 更新UI
}

void QT_grpc_callbackserver::FinishCurrentReactorService(
    GetSpinBox1Reactor* reactor) 
{ 
    std::lock_guard<std::mutex> lock(reactorMapMutex);
    for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
    if (it.value() == reactor) {
        it.value()->Finish(grpc::Status::OK);
      break;
    }
  }
}

void QT_grpc_callbackserver::FinsihAllReactorServices() 
{
    std::lock_guard<std::mutex> lock(reactorMapMutex);
    for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
        it.value()->Finish(grpc::Status::OK);
    }
}

void QT_grpc_callbackserver::AddReactor(quint64 id,
                                        GetSpinBox1Reactor* reactor) 
{
  std::lock_guard<std::mutex> lock(reactorMapMutex);
    reactorMap[id] = reactor;
}

void QT_grpc_callbackserver::RemoveReactor(quint64 id) 
{ 
    std::lock_guard<std::mutex> lock(reactorMapMutex);
    reactorMap.erase(reactorMap.find(id));
}

void QT_grpc_callbackserver::RemoveReactor(GetSpinBox1Reactor* reactor)
{
  std::lock_guard<std::mutex> lock(reactorMapMutex);
    for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
        if (it.value() == reactor) {
            reactorMap.erase(it);
            break;
        }
    }

}

void QT_grpc_callbackserver::SetuiTextEditAppend(const QString& text) 
{
  ui->textEdit->append(text);
}

qint64 QT_grpc_callbackserver::getSpinBoxValue() 
{
  return static_cast<qint64>(ui->spinBox->value());
}

void QT_grpc_callbackserver::on_shutdownButton_clicked() 
{
    std::unique_lock<std::mutex> lock(reactorMapMutex);
    if (reactorMap.size()) {
      lock.unlock();
      ui->pushButton->setEnabled(false);  // 防止重复点击
      ui->textEdit->append("Shutting down server...");
      FinsihAllReactorServices();
      ui->textEdit->append("Shutdown initiated (will complete shortly)...");
      emit shutdownRequested();
    }  
}

void QT_grpc_callbackserver::runServer() 
{
    // 切勿阻塞主线程，影响UI响应
    serverThread = QThread::create([this]() {
    std::string server_address("0.0.0.0:50051");

    ControllerServiceImpl service;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    server = builder.BuildAndStart();  
    std::cout << "Async Reactor Server listening on " << server_address
              << std::endl;
    ui->textEdit->append("Async Reactor Server listening on " + QString(server_address.data()));
    
     // 添加 shutdown 处理
    QObject::connect(
        this, &QT_grpc_callbackserver::shutdownRequested,
        [this]() {  
          if (server) {     
            server->Shutdown(std::chrono::system_clock::now() +
                             std::chrono::milliseconds(1000));
            server->Wait();  // 等待直至服务器完全关闭
          }
          emit serverShutdownComplete();  // 通知UI
        }
        );
    
    server->Wait();// 等待直至服务器完全关闭
    });
    serverThread->start();

}

void QT_grpc_callbackserver::runMonitor() 
{
  //注意：
  //1、父对象在另一个线程，不能作为子对象的 parent
  //2、跨线程访问 UI 元素是不安全的，需要通过信号槽机制进行通信，或invokeMethod
  m_workerThread = new QThread(this);
  auto spinBoxValueGetter = [this]() -> int64_t {
    // 在 worker 线程中，使用 BlockingQueuedConnection 从主线程安全获得值
    qint64 value = 0;
    //直接的同步跨线程调用方式。它会把调用转发到主线程并阻塞调用线程直到返回
    QMetaObject::invokeMethod(this, "getSpinBoxValue",
                              Qt::BlockingQueuedConnection,
                              Q_RETURN_ARG(qint64, value));
    return static_cast<int64_t>(value);
  };
  // 不为 worker 指定 parent，避免跨线程父子关系
  m_worker = new MonitorWorker(spinBoxValueGetter);
  // 把 worker 移动到线程（必须在 start 之前）
  m_worker->moveToThread(m_workerThread);
  // 信号槽使用队列连接，保证跨线程安全
  connect(m_worker, &MonitorWorker::valueChanged, this,
          &QT_grpc_callbackserver::onValueChanged, Qt::QueuedConnection);
  connect(
      m_worker, &MonitorWorker::errorOccurred, this,
      [this](const QString& msg) { ui->textEdit->append(msg); },
      Qt::QueuedConnection);

  // 线程结束时 delete worker（在 worker 所在线程安全触发 deleteLater）
  connect(m_workerThread, &QThread::finished, m_worker, &QObject::deleteLater,
          Qt::QueuedConnection);
  connect(m_worker, &MonitorWorker::finished, m_workerThread, &QThread::quit,
          Qt::QueuedConnection);

  m_workerThread->start();

  // 在 worker 所在线程调用 startMonitoring（使用队列方式调用）
  QMetaObject::invokeMethod(m_worker, "startMonitoring", Qt::QueuedConnection, 
                            Q_ARG(int, 50));



  // m_workerThread = QThread::create([this]()
  //{
  //  auto spinBoxValueGetter = [this]() -> int64_t {
  //    return static_cast<int64_t>(ui->spinBox->value());
  //  };
  //  m_worker = new MonitorWorker(spinBoxValueGetter, this);
  //  // 连接信号槽
  //  connect(m_worker, &MonitorWorker::valueChanged, this,
  //          &QT_grpc_callbackserver::onValueChanged);
  //  connect(m_workerThread, &QThread::finished, m_worker,
  //          &QObject::deleteLater);
  //  connect(m_worker, &MonitorWorker::finished, m_workerThread, &QThread::quit);
  //  QMetaObject::invokeMethod(m_worker, "startMonitoring",
  //                            Q_ARG(int, 50));  // 50ms间隔
  //  });
  //m_workerThread->start();
}

void QT_grpc_callbackserver::on_receive_qspinbox_valueChanged(int value) 
{
    QString str = QString::number(value);
    std::lock_guard<std::mutex> lock(reactorMapMutex);
    if (reactorMap.size()) {
        ui->textEdit->append(QString(u8"Has send message: ") + str);
        for (auto it = reactorMap.begin(); it != reactorMap.end(); it++) {
        it.value()->sendSpinBoxValue(value);  // 触发gRPC流式写入
        }
    } else {
        ui->textEdit->append(QString(u8"Client is not connected ") + str);
    }
}

GetSpinBox1Reactor::GetSpinBox1Reactor()
{
    std::cout << "Client subscribed for logs (Async Reactor)." << std::endl;
}

void GetSpinBox1Reactor::OnDone() 
{ 
    if (mainWindowPtr) {
      //mainWindowPtr->ClearCurrentReactor();  // 通知UI清除引用
      mainWindowPtr->RemoveReactor(this);    // 从map中移除
    }
    delete this;
}

void GetSpinBox1Reactor::OnCancel()
{
  if (mainWindowPtr) {
    //mainWindowPtr->ClearCurrentReactor();  // 通知UI清除引用
    mainWindowPtr->RemoveReactor(this); 
    Finish(grpc::Status::OK);
  }
}

void GetSpinBox1Reactor::OnWriteDone(bool ok) 
{
  if (!ok) {
    Finish(grpc::Status::OK);
    return;
  }
  bool shouldStartWrite = false;
  int valueToWrite = 0;
  {
    std::lock_guard<std::mutex> lock(writeMutex);
    if (hasNewValue) {
      valueToWrite = latestValue;
      hasNewValue = false;
      shouldStartWrite = true;
    } else {
      isWriting = false;
    }
  }
  if (shouldStartWrite) {
    response.set_spinbox_value(valueToWrite);
    StartWrite(&response);
  }
}

void GetSpinBox1Reactor::sendSpinBoxValue(int value) 
{
  bool shouldStartWrite = false;
  {
    std::lock_guard<std::mutex> lock(writeMutex);
    latestValue = value;
    hasNewValue = true;
    if (!isWriting) {
      isWriting = true;
      hasNewValue = false;
      shouldStartWrite = true;
    }
  }
  if (shouldStartWrite) {
    response.set_spinbox_value(value);
    StartWrite(&response);  
  }
 
}

grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse>* ControllerServiceImpl::GetSpinBox1(
    grpc::CallbackServerContext* context,
    const controller::GetSpinBox1Request* request) 
{
  // 创建reactor时传入QT_grpc_callbackserver指针
    auto reactor = new GetSpinBox1Reactor();
    mainWindowPtr->AddReactor(reinterpret_cast<quint64>(reactor), reactor);
    return reactor;
}

MonitorWorker::MonitorWorker(std::function<int64_t()> valueGetter,
                             QObject* parent)
    : QObject(parent),
      m_valueGetter(valueGetter),
      m_monitoring(false),
      m_intervalMs(100) {}

MonitorWorker::~MonitorWorker() { stopMonitoring(); }

void MonitorWorker::startMonitoring(int intervalMs) {
  if (m_monitoring) {
    return;
  }

  m_intervalMs = intervalMs;
  m_monitoring = true;

  try {
    // 可能抛出异常的初始值获取
    m_lastValue = m_valueGetter();

    // 使用单次定时器实现循环检查
    QTimer::singleShot(m_intervalMs, this,
                       &MonitorWorker::checkValue);  // 启动第一次检查
  } catch (const std::exception& e) {
    emit errorOccurred(
        QString("Failed to get initial value: %1").arg(e.what()));
  }
}

void MonitorWorker::stopMonitoring()
{
  m_monitoring = false; 
}

void MonitorWorker::checkValue() {
  if (!m_monitoring) {
    emit finished();
    return;
  }

  try {
    int64_t currentValue = m_valueGetter();
    if (currentValue != m_lastValue) {
      emit valueChanged(m_lastValue, currentValue);
      m_lastValue = currentValue;
    }

    // 安排下一次检查
    if (m_monitoring) {
      QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
    } else {
      emit finished();
    }
  } catch (const std::exception& e) {
    emit errorOccurred(QString("Error checking value: %1").arg(e.what()));
    if (m_monitoring) {
      QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
    }
  } catch (...) {
    emit errorOccurred("Unknown error checking value");
    if (m_monitoring) {
      QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
    }
  }
}

