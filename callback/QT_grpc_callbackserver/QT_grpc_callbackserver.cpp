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
    connect(ui->pushButton, &QPushButton::clicked, this,
        &QT_grpc_callbackserver::on_shutdownButton_clicked);  // 连接关闭按钮
    connect(this, &QT_grpc_callbackserver::serverShutdownComplete, [this]() {
        ui->textEdit->append("Server shutdown complete.");
        ui->pushButton->setEnabled(true);
    });  // 连接服务器关闭完成信号
    connect(ui->pushButton_2, &QPushButton::clicked, this,
            &QT_grpc_callbackserver::on_pushButton2_clicked);  // 连接添加监视按钮
    mainWindowPtr = this;  // 初始化全局指针
    runServer();// 启动gRPC服务器,基于QT界面事件触发的
    runMonitor();          // 启动监视器
}

QT_grpc_callbackserver::~QT_grpc_callbackserver()
{
    serverThread->quit();
    stopMonitoring();
    delete ui; 
}

void QT_grpc_callbackserver::stopMonitoring() {
  if (MonitorWorker::getInstance()) {
    MonitorWorker::getInstance()->stopAllMonitoring();
    // MonitorWorker将在m_workerThread 线程结束时被删除
    // 断开所有连接，防止 MonitorWorker 在删除过程中访问已析构的对象
    QObject::disconnect(MonitorWorker::getInstance(), nullptr, this, nullptr);
  }
  if (m_workerThread && m_workerThread->isRunning()) {
    m_workerThread->quit();
    m_workerThread->wait();  // 等待线程结束
  }
}

void QT_grpc_callbackserver::on_pushButton2_clicked() 
{
  auto spinBoxValueGetter = [this]() -> QVariant {
    qint64 value = 0;
    QMetaObject::invokeMethod(this, "getSpinBoxValue",
                              Qt::BlockingQueuedConnection,
                              Q_RETURN_ARG(qint64, value));
    return QVariant::fromValue(value);
  };
  MonitorWorker::getInstance()->registerValueGetter("spinbox1",
                                                    spinBoxValueGetter);

  connect(
    MonitorWorker::getInstance(), &MonitorWorker::valueChanged, this,
    [this](const QString& key, const QVariant& oldValue,
            const QVariant& newValue) {
      if (key == "spinbox1") {  // 检查是否是spinbox的更新
        int value = newValue.toInt();
        send_value_changed(value);
      }
    },
    Qt::QueuedConnection);
  // 启动对 "spinbox1" 的监控，间隔 50ms
  QMetaObject::invokeMethod(MonitorWorker::getInstance(), "startMonitoring",
                            Qt::QueuedConnection, Q_ARG(QString, "spinbox1"),
                            Q_ARG(int, 50));
}

void QT_grpc_callbackserver::onValueChanged(const QString& key,
                                            QVariant oldValue,
                                            QVariant newValue) {
  ui->textEdit->append(
      QString("Value changed - %1: from %2 to %3")
          .arg(key)
          .arg(oldValue.toString())
                           .arg(newValue.toString()));
  // 更新UI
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
    ui->pushButton->setEnabled(false);  // 防止重复点击
    ui->textEdit->append("Shutting down server...");
    ui->textEdit->append("Shutdown initiated (will complete shortly)...");
    emit shutdownRequested();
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
  //2、跨线程访问 UI 元素是不安全的，需要通过信号槽机制进行通信，或invokeMethod，此处需特别注意，容易造成死锁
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

    // 把 worker 移动到线程（必须在 start 之前）
  MonitorWorker::getInstance()->moveToThread(m_workerThread);

  MonitorWorker::getInstance()->registerValueGetter("doublespinbox1",
                                                 doubleSpinBoxValueGetter);

  // 信号槽使用队列连接，保证跨线程安全
  connect(MonitorWorker::getInstance(), &MonitorWorker::valueChanged, this,
          &QT_grpc_callbackserver::onValueChanged, Qt::QueuedConnection);//链接将变量修改信息传递到ui
  connect(
      MonitorWorker::getInstance(), &MonitorWorker::valueChanged, this,
      [this](const QString& key, const QVariant& oldValue,
             const QVariant& newValue) {
        if (key == "doublespinbox1") {  // 检查是否是double spinbox的更新
          double value = newValue.toDouble();
          send_double_value_changed(value);
        }
      },
      Qt::QueuedConnection);

  connect(
      MonitorWorker::getInstance(), &MonitorWorker::errorOccurred, this,
      [this](const QString& msg) { ui->textEdit->append(msg); },
      Qt::QueuedConnection);//链接将错误信息传递到UI

  // 线程结束时 delete worker（在 worker 所在线程安全触发 deleteLater）
  connect(m_workerThread, &QThread::finished, MonitorWorker::getInstance(),
          &QObject::deleteLater,
          Qt::QueuedConnection);

  connect(MonitorWorker::getInstance(), &MonitorWorker::finished,
          m_workerThread, &QThread::quit,
          Qt::QueuedConnection);

  m_workerThread->start();  // 启动线程

  // worker 开始监视（异步队列）
  QMetaObject::invokeMethod(MonitorWorker::getInstance(), "startAllMonitoring",
                            Qt::QueuedConnection, 
                            Q_ARG(int, 50));

}

GetSpinBox1Reactor::GetSpinBox1Reactor(QObject* parent) : QObject(parent)
{
    std::cout << "Client subscribed for GetSpinBox1Reactor (Async Reactor)." << std::endl;
  if (mainWindowPtr) {
      QObject::connect(mainWindowPtr,
                       &QT_grpc_callbackserver::send_value_changed, this, &GetSpinBox1Reactor::sendSpinBoxValue,
                     Qt::DirectConnection);
  }

}

void GetSpinBox1Reactor::OnDone() 
{ 
    delete this;
}

void GetSpinBox1Reactor::OnCancel()
{
    Finish(grpc::Status::OK);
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

GetDoubleSpinBox1Reactor::GetDoubleSpinBox1Reactor(QObject* parent)
    : QObject(parent),
      grpc::ServerWriteReactor<controller::GetDoubleSpinBox1Resopnse>() 
{
  std::cout << "Client subscribed for GetDoubleSpinBox1Reactor (Async Reactor)."
            << std::endl;
  if (mainWindowPtr) {
    QObject::connect(mainWindowPtr,
                     &QT_grpc_callbackserver::send_double_value_changed, this,
                     &GetDoubleSpinBox1Reactor::sendDoubleSpinBoxValue,
                     Qt::DirectConnection);
  }
}

void GetDoubleSpinBox1Reactor::OnDone() 
{
  delete this;
}

void GetDoubleSpinBox1Reactor::OnCancel() 
{
  Finish(grpc::Status::OK);
}

void GetDoubleSpinBox1Reactor::OnWriteDone(bool ok)
{
  if (!ok) {
    Finish(grpc::Status::OK);
    return;
  }
  bool shouldStartWrite = false;
  double valueToWrite = 0;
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
    response.set_doublespinbox_value(valueToWrite);
    StartWrite(&response);
  }
}

void GetDoubleSpinBox1Reactor::sendDoubleSpinBoxValue(double value) 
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
    response.set_doublespinbox_value(value);
    StartWrite(&response);
  }
}

void GetSpinBox1Reactor::sendSpinBoxValue(int value) {
  bool shouldStartWrite = false;  // 是否需要启动写操作
  {                               // 总的来说就是避免多次写入冲突，grpc使用规范
    std::lock_guard<std::mutex> lock(writeMutex);  // 保护写入操作的线程安全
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
    return reactor;
}

grpc::ServerWriteReactor<controller::GetDoubleSpinBox1Resopnse>*
ControllerServiceImpl::GetDoubleSpinBox1(
    grpc::CallbackServerContext* context,
    const controller::GetSpinBox1Request* request) 
{
  auto reactor = new GetDoubleSpinBox1Reactor();
  return reactor;
}

MonitorWorker::MonitorWorker() {}

MonitorWorker::~MonitorWorker() { stopAllMonitoring(); }

void MonitorWorker::startAllMonitoring(int intervalMs) {

  if (m_valueGetters.isEmpty()) {
    emit errorOccurred("Monitor key not registered.");
    return;
  }
  QMutexLocker locker(&m_mapMutex);

  // 如果提供了间隔时间，更新统一的间隔时间
  if (intervalMs > 0) {
    m_intervalMs = intervalMs;
  }
  for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
       ++it) {
    it.value() = true;
  }
  // 如果是第一个启动的监控项，安排初始检查
  if (!m_checkScheduled) {
    // 将所有已注册 key 的监控标志置为 true
    m_checkScheduled = true;
    QTimer::singleShot(m_intervalMs, this, [this]() {
      QMutexLocker locker(&m_mapMutex);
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
  QMutexLocker locker(&m_mapMutex);
  if (!m_valueGetters.contains(key)) {
    m_valueGetters[key] = getter;
    m_monitoringFlags[key] = false;
    m_lastValues[key] = QVariant();
  }
}

void MonitorWorker::startMonitoring(const QString& key, int intervalMs) 
{
  if (m_valueGetters.isEmpty()) {
    emit errorOccurred("Monitor key not registered.");
    return;
  }
  QMutexLocker locker(&m_mapMutex);

  // 如果提供了间隔时间，更新统一的间隔时间
  if (intervalMs > 0) {
    m_intervalMs = intervalMs;
  }
  for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
       ++it) {
    if (it.key() == key) {
      it.value() = true;
    }
  }
  // 如果是第一个启动的监控项，安排初始检查
  if (!m_checkScheduled) {
    m_checkScheduled = true;
    QTimer::singleShot(m_intervalMs, this, [this]() {
      QMutexLocker locker(&m_mapMutex);
      locker.unlock();
      checkValue();
    });
  }
}

void MonitorWorker::stopMonitoring(const QString& key) {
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

//void MonitorWorker::checkValue() {
//  QMutexLocker locker(&m_mapMutex);
//  for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
//       ++it) 
//  {
//    const QString& key = it.key();
//    if (!it.value() || !m_valueGetters.contains(key)) {  // 未启用监控或未注册获取函数
//      continue;
//    }
//    // 释放锁以便获取值（避免在持有锁时执行可能耗时的操作）
//    locker.unlock();
//
//    try 
//    {
//      QVariant currentValue = m_valueGetters[key]();  // 调用函数获取当前值
//      QMutexLocker relocker(&m_mapMutex);
//      QVariant last = m_lastValues.value(key);
//      if (!last.isValid() || currentValue != last) {
//        QVariant oldValue = last;
//        m_lastValues[key] = currentValue;
//
//        // 释放锁以便发出信号
//        relocker.unlock();
//        emit valueChanged(key, oldValue, currentValue);
//      }
//    } catch (const std::exception& e)
//    {
//      emit errorOccurred("Error checking value for " + key + ": " +
//                         QString::fromStdString(e.what()));
//    } catch (...) {
//      emit errorOccurred("Unknown error checking value for " + key);
//    }
//    locker.relock();
//  }
//  // 重新检查是否有活动的监控（可能在检查过程中状态已改变）
//  bool hasActive = false;
//  for (const auto& flag : m_monitoringFlags) {
//    if (flag) {
//      hasActive = true;
//      break;
//    }
//  }
//
//  if (hasActive) {
//    // 使用统一的 m_intervalMs 安排下一次检查
//    QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
//  } else {
//    // emit finished();// 所有监控已停止，发出 finished 信号，可选
//  }
//}

void MonitorWorker::checkValue() {
  /*
  1. 先在锁内获取需要检查的键列表和获取器函数（复制函数对象）
  m_valueGetters存储函数对象会被调用，可能会产生跨线程调用，造成死锁或性能问题

  auto spinBoxValueGetter = [this]() -> QVariant { qint64 value = 0;
    QMetaObject::invokeMethod(this, "getSpinBoxValue",
                              Qt::BlockingQueuedConnection,
                              Q_RETURN_ARG(qint64, value));
    return QVariant::fromValue(value);
  };//包装函数对象
  QMutexLocker locker(&m_mapMutex); // 锁定映射数据结构
  QVariant currentValue = m_valueGetters[key]();//调用函数对象获取值，此函数对象会跨线程调用QT_grpc_callbackserver的方法（invokeMethod）
  此时UI线程会尝试获取m_mapMutex锁
  但MonitorWorker所在线程已获取锁，等待m_valueGetters[key]()调用完毕，造成死锁

  **锁内只做必要数据复制，锁外执行实际操作**
  */ 

  QMap<QString, std::function<QVariant()>> gettersToCheck;
  {
    QMutexLocker locker(&m_mapMutex);
    for (auto it = m_monitoringFlags.begin(); it != m_monitoringFlags.end();
         ++it) {
      if (it.value() && m_valueGetters.contains(it.key())) {
        gettersToCheck.insert(it.key(), m_valueGetters[it.key()]);
      }
    }
  }

  // 2. 无锁状态下执行获取器函数
  QMap<QString, QVariant> currentValues;
  for (auto it = gettersToCheck.begin(); it != gettersToCheck.end(); ++it) {
    try {
      currentValues.insert(it.key(), it.value()());
    } catch (const std::exception& e) {
      emit errorOccurred("Error checking value for " + it.key() + ": " +
                         QString::fromStdString(e.what()));
    } catch (...) {
      emit errorOccurred("Unknown error checking value for " + it.key());
    }
  }
  // 3. 检查值变化并更新（在锁内）
  QList<QPair<QString, QPair<QVariant, QVariant>>> changedValues;
  {
    QMutexLocker locker(&m_mapMutex);
    for (auto it = currentValues.begin(); it != currentValues.end(); ++it) {
      const QString& key = it.key();
      const QVariant& currentValue = it.value();
      QVariant last = m_lastValues.value(key);
      if (!last.isValid() || currentValue != last) {
        changedValues.append(qMakePair(key, qMakePair(last, currentValue)));
        m_lastValues[key] = currentValue;
      }
    }
  }
  // 4. 无锁状态下发出变化信号
  for (const auto& change : changedValues) {
    emit valueChanged(change.first, change.second.first, change.second.second);
  }
  // 5. 检查是否有活动监控并安排下一次检查
  bool hasActive = false;
  {
    QMutexLocker locker(&m_mapMutex);
    for (const auto& flag : m_monitoringFlags.values()) {
      if (flag) {
        hasActive = true;
        break;
      }
    }
    if (hasActive) {
      QTimer::singleShot(m_intervalMs, this, &MonitorWorker::checkValue);
    }
  }
}

