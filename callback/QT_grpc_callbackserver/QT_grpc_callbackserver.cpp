#include "QT_grpc_callbackserver.h"
#include <QTimer>
#include <QDebug>
#include <QThread>
// 定义 MonitorWorker 的静态成员
QScopedPointer<MonitorWorker, QScopedPointerDeleter<MonitorWorker>>
    MonitorWorker::m_instance;
QMutex MonitorWorker::m_mutex;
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
    runServer();// 启动gRPC服务器,基于QT界面事件触发的
    runMonitor();          // 启动监视器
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
    m_worker->stopAllMonitoring();
  }
  if (m_workerThread && m_workerThread->isRunning()) {
    m_workerThread->quit();
    m_workerThread->wait();  // 等待线程结束
  }
}

void QT_grpc_callbackserver::onValueChanged(const QString& key,
                                            QVariant oldValue,
                                            QVariant newValue) {
    qDebug() << key << ": changed from " << oldValue << " to " << newValue;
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

double QT_grpc_callbackserver::getDoubleSpinBoxValue() 
{
  return ui->doubleSpinBox->value(); 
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

  auto spinBoxValueGetter = [this]() -> QVariant {
    qint64 value = 0;
    QMetaObject::invokeMethod(this, "getSpinBoxValue",
                              Qt::BlockingQueuedConnection,
                              Q_RETURN_ARG(qint64, value));
    return QVariant::fromValue(value);
  };
  auto doubleSpinBoxValueGetter = [this]() -> QVariant {
    double value = 0.0;
    QMetaObject::invokeMethod(this, "getDoubleSpinBoxValue",
                              Qt::BlockingQueuedConnection,
                              Q_RETURN_ARG(double, value));
    return QVariant::fromValue(value);
  };

   // 注册监控项（使用单例）
  MonitorWorker::getInstance()->registerValueGetter("spinbox1",
                                                 spinBoxValueGetter);
  MonitorWorker::getInstance()->registerValueGetter("doublespinbox1",
                                                 doubleSpinBoxValueGetter);

  // 把 worker 移动到线程（必须在 start 之前）
  MonitorWorker::getInstance()->moveToThread(m_workerThread);

  // 信号槽使用队列连接，保证跨线程安全
  connect(MonitorWorker::getInstance(), &MonitorWorker::valueChanged, this,
          &QT_grpc_callbackserver::onValueChanged, Qt::QueuedConnection);
  connect(
      MonitorWorker::getInstance(), &MonitorWorker::errorOccurred, this,
      [this](const QString& msg) { ui->textEdit->append(msg); },
      Qt::QueuedConnection);

  // 线程结束时 delete worker（在 worker 所在线程安全触发 deleteLater）
  connect(m_workerThread, &QThread::finished, MonitorWorker::getInstance(),
          &QObject::deleteLater,
          Qt::QueuedConnection);
  connect(MonitorWorker::getInstance(), &MonitorWorker::finished,
          m_workerThread, &QThread::quit,
          Qt::QueuedConnection);

  m_workerThread->start();  // 启动线程

  // worker 开始监视（异步队列）
  QMetaObject::invokeMethod(MonitorWorker::getInstance(), "startMonitoring",
                            Qt::QueuedConnection, 
                            Q_ARG(int, 50));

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
    std::cout << "Client subscribed for GetSpinBox1Reactor (Async Reactor)." << std::endl;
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

GetDoubleSpinBox1Reactor::GetDoubleSpinBox1Reactor() 
{
  std::cout << "Client subscribed for GetDoubleSpinBox1Reactor (Async Reactor)."
            << std::endl;
}

void GetDoubleSpinBox1Reactor::OnDone() 
{
  if (mainWindowPtr) {
    // mainWindowPtr->ClearCurrentReactor();  // 通知UI清除引用
    mainWindowPtr->RemoveReactor(this);  // 从map中移除
  }
  delete this;
}

void GetDoubleSpinBox1Reactor::OnCancel() {}

void GetDoubleSpinBox1Reactor::OnWriteDone(bool ok) {}

void GetSpinBox1Reactor::sendSpinBoxValue(int value) {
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

MonitorWorker::MonitorWorker() {}

MonitorWorker::~MonitorWorker() { stopAllMonitoring(); }

void MonitorWorker::startMonitoring(int intervalMs) {

  if (m_valueGetters.isEmpty()) {
    emit errorOccurred("Monitor key not registered.");
    return;
  }
  QMutexLocker locker(&m_mapMutex);

  // 如果提供了间隔时间，更新统一的间隔时间
  if (intervalMs > 0) {
    m_intervalMs = intervalMs;
  }
  // 如果是第一个启动的监控项，安排初始检查
  if (!m_checkScheduled) {
    // 将所有已注册 key 的监控标志置为 true
    for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
         ++it) {
      it.value() = true;
    }
    m_checkScheduled = true;
    QTimer::singleShot(m_intervalMs, this, [this]() {
      QMutexLocker locker(&m_mapMutex);
      m_checkScheduled = false;
      locker.unlock();
      checkValue();
    });
  }
}

MonitorWorker* MonitorWorker::getInstance() 
{
  QMutexLocker locker(&m_mutex);
  if (m_instance.isNull()) {
    m_instance.reset(new MonitorWorker());
    // 将单例对象移动到专用监控线程
    //static QThread* monitorThread = new QThread();
    //m_instance->moveToThread(monitorThread);
    //monitorThread->start();
  }
  return m_instance.data();
}

void MonitorWorker::registerValueGetter(const QString& key,
                                        std::function<QVariant()> getter) 
{
  QMutexLocker locker(&m_mutex);
  if (!m_valueGetters.contains(key)) {
    m_valueGetters[key] = getter;
    m_monitoringFlags[key] = false;
    m_lastValues[key] = QVariant();
  }
}

void MonitorWorker::stopMonitoring(const QString& key) 
{
  QMutexLocker locker(&m_mapMutex);
  for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
       it++) {
    it.value() = false;
  }
}

  // 停止所有监控
void MonitorWorker::stopAllMonitoring() 
{
  QMutexLocker locker(&m_mapMutex);
  for (auto& flag : m_monitoringFlags) {
    flag = false;
  }
}

void MonitorWorker::checkValue() {
  QMutexLocker locker(&m_mapMutex);
  for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
       ++it) {
    const QString& key = it.key();
    if (!it.value() || !m_valueGetters.contains(key)) {
      continue;
    }
    // 释放锁以便获取值（避免在持有锁时执行可能耗时的操作）
    locker.unlock();

    try 
    {
      QVariant currentValue = m_valueGetters[key]();
      QMutexLocker relocker(&m_mapMutex);
      QVariant last = m_lastValues.value(key);
      if (!last.isValid() || currentValue != last) {
        QVariant oldValue = last;
        m_lastValues[key] = currentValue;

        // 释放锁以便发出信号
        relocker.unlock();
        emit valueChanged(key, oldValue, currentValue);
      }
    } catch (const std::exception& e)
    {
      emit errorOccurred("Error checking value for " + key + ": " +
                         QString::fromStdString(e.what()));
    } catch (...) {
      emit errorOccurred("Unknown error checking value for " + key);
    }
    locker.relock();
  }
  // 重新检查是否有活动的监控（可能在检查过程中状态已改变）
  bool hasActive = false;
  for (const auto& flag : m_monitoringFlags) {
    if (flag) {
      hasActive = true;
      break;
    }
  }

  if (hasActive) {
    // 使用统一的 m_intervalMs 安排下一次检查
    QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
  } else {
    emit finished();
  }
}

