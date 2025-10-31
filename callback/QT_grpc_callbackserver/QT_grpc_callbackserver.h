#pragma once

#include <QtWidgets/QMainWindow>
#include "ui_QT_grpc_callbackserver.h"
#include <mutex>
#include "controller.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <QThread>
#include <QMap>
#include <QObject>
#include <QAtomicInteger>
#include <functional>
QT_BEGIN_NAMESPACE
namespace Ui { class QT_grpc_callbackserverClass; };
QT_END_NAMESPACE

class GetSpinBox1Reactor
    : public grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse> {
 public:
  GetSpinBox1Reactor();
  void OnDone() override;
  void OnCancel() override;
  void OnWriteDone(bool ok) override;
  void sendSpinBoxValue(int value);

 private:
  controller::GetSpinBox1Resopnse response;
  std::mutex writeMutex;     // 保护写入操作的线程安全
  bool hasNewValue = false;  // 是否有新值待发送
  bool isWriting = false;  // 是否正在写入
  int latestValue = 0;    // 最新的值

};

class ControllerServiceImpl : public controller::Controller::CallbackService {
 public:
  grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse>* GetSpinBox1(
      grpc::CallbackServerContext* context,
      const controller::GetSpinBox1Request* request) override;
};

class MonitorWorker : public QObject {
  Q_OBJECT

 public:
  explicit MonitorWorker(std::function<int64_t()> valueGetter,
                         QObject* parent = nullptr);
  ~MonitorWorker();

 public slots:
  void startMonitoring(int intervalMs = 100);
  void stopMonitoring();

 signals:
  void valueChanged(int64_t oldValue, int64_t newValue);
  void errorOccurred(const QString& error);
  void finished();

 private slots:
  void checkValue();

 private:
  std::function<int64_t()> m_valueGetter;  // 获取值的函数
  QAtomicInteger<bool> m_monitoring;       // 是否正在监视
  int m_intervalMs;                        // 监视间隔时间（毫秒）
  int64_t m_lastValue;                     // 上一次获取的值
};

class QT_grpc_callbackserver : public QMainWindow
{
    Q_OBJECT

public:
    QT_grpc_callbackserver(QWidget *parent = nullptr);
    ~QT_grpc_callbackserver();
    void FinishCurrentReactorService(GetSpinBox1Reactor* reactor);
    void FinsihAllReactorServices(); 
    void AddReactor(quint64 id, GetSpinBox1Reactor* reactor);
    void RemoveReactor(quint64 id);
    void RemoveReactor(GetSpinBox1Reactor* reactor);
    mutable std::mutex reactorMapMutex;  // 保护reactorMapMutex的线程安全
    void SetuiTextEditAppend(const QString& text);
    qint64 getSpinBoxValue();
   public slots:
    void on_receive_qspinbox_valueChanged(int value);
    void on_shutdownButton_clicked();

    void onValueChanged(int64_t oldValue, int64_t newValue);
    void stopMonitoring();
   signals:
    void send_value_changed(int value);
    void serverShutdownComplete();
    void shutdownRequested();
    

   private:
    Ui::QT_grpc_callbackserverClass* ui;
    void runServer();
    void runMonitor();
    std::unique_ptr<grpc::Server> server;
    QMap<quint64, GetSpinBox1Reactor*> reactorMap;  // 保存所有活跃的reactor
    QThread *serverThread;

    QThread* m_workerThread;
    MonitorWorker* m_worker;
};




